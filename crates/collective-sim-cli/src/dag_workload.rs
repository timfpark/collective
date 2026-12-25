//! Generic synthetic Merkle DAG generator, editor, and verified leaf reader
//! layered directly on `collective-host`'s schema-agnostic `DagNode` (`0x85`)
//! APIs (ADRs 0002, 0003, 0008, 0009, and 0010).

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{
    AccessGrantResolver, DagNode, DagNodeNavError, DagTraversalError, Host, ObjectEncryption,
    PublishAccessEnvelope, PublishError, PublishOptions, PublishedAccessEnvelope, ReadTelemetry,
};
use collective_object::{Cid, CompressionCodec, EncodedObject, ObjectRef};
use collective_runtime::{CancellationToken, ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use crate::config::{DagSpec, EditMutationSpec, FixturePublishMode};

/// Format one branch-level child digit into a fixed-width canonical byte key
/// whose unsigned-byte lexicographic order matches numeric order for all
/// digits `< 10_000` (exceeding normative `max_links = 4096`).
#[must_use]
pub fn dag_branch_key(digit: usize) -> Vec<u8> {
    format!("c{digit:04}").into_bytes()
}

/// Compute the canonical root-to-leaf path keys for `leaf_index` in a synthetic
/// DAG of `(depth, fan_out)`.
#[must_use]
pub fn dag_leaf_path(leaf_index: usize, depth: usize, fan_out: usize) -> Vec<Vec<u8>> {
    if depth == 0 {
        return Vec::new();
    }
    let mut digits = vec![0usize; depth];
    let mut remaining = leaf_index;
    for slot in digits.iter_mut().rev() {
        *slot = remaining % fan_out;
        remaining /= fan_out;
    }
    digits.into_iter().map(dag_branch_key).collect()
}

/// Return all sorted `leaf_index` values in `0..leaf_count` falling beneath the
/// branch digit `prefix` in a synthetic DAG of `(depth, fan_out)`.
#[must_use]
pub fn dag_leaves_under_prefix(
    prefix: &[usize],
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
) -> Vec<usize> {
    if depth == 0 || prefix.is_empty() || prefix.len() > depth {
        return Vec::new();
    }
    let mut start: u128 = 0;
    for &digit in prefix {
        start = start
            .saturating_mul(fan_out as u128)
            .saturating_add(digit as u128);
    }
    let mut span: u128 = 1;
    for _ in prefix.len()..depth {
        start = start.saturating_mul(fan_out as u128);
        span = span.saturating_mul(fan_out as u128);
    }
    let end = start.saturating_add(span).min(leaf_count as u128);
    if start >= end {
        return Vec::new();
    }
    ((start as usize)..(end as usize)).collect()
}

/// Deterministically generate `byte_len` opaque synthetic leaf bytes keyed by
/// `(leaf_index, revision)`.
#[must_use]
pub fn generate_dag_leaf_payload(leaf_index: usize, revision: u64, byte_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(byte_len);
    let mut block_idx: u64 = 0;
    while out.len() < byte_len {
        let mut hasher = Sha256::new();
        hasher.update(b"collective-sim-cli:synthetic-dag-leaf:v1\0");
        hasher.update((leaf_index as u64).to_le_bytes());
        hasher.update(revision.to_le_bytes());
        hasher.update((byte_len as u64).to_le_bytes());
        hasher.update(block_idx.to_le_bytes());
        let digest = hasher.finalize();
        let take = (byte_len - out.len()).min(digest.len());
        out.extend_from_slice(&digest[..take]);
        block_idx = block_idx.saturating_add(1);
    }
    out
}

/// Apply deterministic Stage 2 `mutation` to `old_bytes` for `(leaf_index,
/// revision)`, guaranteeing the output differs from `old_bytes` by at least
/// one byte (preventing ADR 0008 no-op edits).
#[must_use]
pub fn mutate_dag_leaf_payload(
    old_bytes: &[u8],
    leaf_index: usize,
    revision: u64,
    mutation: EditMutationSpec,
) -> Vec<u8> {
    match mutation {
        EditMutationSpec::InPlace => {
            let mut updated = old_bytes.to_vec();
            if updated.is_empty() {
                updated.push(0x01);
            } else {
                let mut hasher = Sha256::new();
                hasher.update(b"collective-sim-cli:in-place-mutation:v1\0");
                hasher.update((leaf_index as u64).to_le_bytes());
                hasher.update(revision.to_le_bytes());
                hasher.update(old_bytes);
                let digest = hasher.finalize();
                let patch_len = updated.len().min(8);
                for i in 0..patch_len {
                    updated[i] ^= digest[i];
                }
                if updated.as_slice() == old_bytes {
                    updated[0] ^= 0x01;
                }
            }
            updated
        }
        EditMutationSpec::Replace { new_leaf_bytes } => {
            let target_len = new_leaf_bytes.unwrap_or(old_bytes.len()).max(1);
            let mut updated = generate_dag_leaf_payload(leaf_index, revision, target_len);
            if updated.as_slice() == old_bytes {
                updated[0] ^= 0x01;
            }
            updated
        }
        EditMutationSpec::PrependInsert { insert_bytes } => {
            let prefix = generate_dag_leaf_payload(leaf_index, revision, insert_bytes.max(1));
            let mut updated = Vec::with_capacity(prefix.len() + old_bytes.len());
            updated.extend_from_slice(&prefix);
            updated.extend_from_slice(old_bytes);
            updated
        }
    }
}

/// Complete durable result of publishing an initial synthetic Merkle DAG on a
/// [`Host`].
#[derive(Clone, Debug)]
pub struct PublishedSyntheticDag {
    pub root_ref: ObjectRef,
    pub access_envelope: Option<PublishedAccessEnvelope>,
    pub leaf_paths: Vec<Vec<Vec<u8>>>,
    pub leaf_refs: Vec<ObjectRef>,
    pub leaf_payloads: Vec<Vec<u8>>,
    pub member_cids: BTreeSet<Cid>,
}

/// Build and durably publish a deterministic synthetic [`DagNode`] Merkle DAG
/// on `host` according to `spec`.
pub async fn publish_synthetic_dag(
    host: &Host,
    spec: &DagSpec,
    size_rng: &mut ChaCha20Rng,
    access_envelope: Option<PublishAccessEnvelope>,
) -> Result<PublishedSyntheticDag, PublishError> {
    let encryption = match spec.publish_mode {
        FixturePublishMode::Public => ObjectEncryption::Public,
        FixturePublishMode::Keyed | FixturePublishMode::KeyedEnvelope => ObjectEncryption::Keyed,
    };

    let mut all_objects: Vec<EncodedObject> = Vec::new();
    let mut member_cids = BTreeSet::new();
    let mut leaf_paths = Vec::with_capacity(spec.leaf_count);
    let mut leaf_refs = Vec::with_capacity(spec.leaf_count);
    let mut leaf_payloads = Vec::with_capacity(spec.leaf_count);

    for leaf_idx in 0..spec.leaf_count {
        let leaf_len = if spec.min_leaf_bytes == spec.max_leaf_bytes {
            spec.min_leaf_bytes
        } else {
            let span = (spec.max_leaf_bytes - spec.min_leaf_bytes) as u64;
            spec.min_leaf_bytes + (size_rng.gen_range_u64(0, span + 1) as usize)
        };
        let payload = generate_dag_leaf_payload(leaf_idx, 0, leaf_len);
        let (encoded, leaf_ref) = host.encode_dag_node(
            &DagNode::Leaf(payload.clone()),
            spec.leaf_compression,
            encryption,
        )?;
        member_cids.insert(leaf_ref.cid().clone());
        all_objects.push(encoded);
        leaf_paths.push(dag_leaf_path(leaf_idx, spec.depth, spec.fan_out));
        leaf_refs.push(leaf_ref);
        leaf_payloads.push(payload);
    }

    let root_ref = if spec.depth == 0 {
        leaf_refs[0].clone()
    } else {
        let mut current_level: Vec<ObjectRef> = leaf_refs.clone();
        for _level in (0..spec.depth).rev() {
            let mut next_level = Vec::with_capacity(current_level.len().div_ceil(spec.fan_out));
            for chunk in current_level.chunks(spec.fan_out) {
                let mut children = BTreeMap::new();
                for (digit, child_ref) in chunk.iter().enumerate() {
                    children.insert(dag_branch_key(digit), child_ref.clone());
                }
                // ADR 0010 writer default: compression = none on interior
                // metadata objects carrying capabilities.
                let (encoded, branch_ref) = host.encode_dag_node(
                    &DagNode::Branch(children),
                    CompressionCodec::NONE,
                    encryption,
                )?;
                member_cids.insert(branch_ref.cid().clone());
                all_objects.push(encoded);
                next_level.push(branch_ref);
            }
            current_level = next_level;
        }
        assert_eq!(
            current_level.len(),
            1,
            "synthetic DAG must converge to one root"
        );
        current_level.pop().expect("single root exists")
    };

    let mut publish_opts = PublishOptions::new().with_pin_roots(spec.pin_published_roots);
    if let Some(env) = access_envelope {
        publish_opts = publish_opts.with_access_envelope(env);
    }

    let published = host
        .publish_dag(all_objects, root_ref.clone(), &publish_opts)
        .await?;

    Ok(PublishedSyntheticDag {
        root_ref: published.root_ref,
        access_envelope: published.access_envelope,
        leaf_paths,
        leaf_refs,
        leaf_payloads,
        member_cids,
    })
}

/// Verified outcome of resolving a synthetic DAG leaf via
/// [`Host::resolve_dag_node_path_with_cancel`].
#[derive(Clone, Debug)]
pub struct DagLeafReadOutcome {
    pub root_cid: Cid,
    pub leaf_cid: Cid,
    pub bytes: Vec<u8>,
    pub telemetry: ReadTelemetry,
}

/// Resolve and CID-verify a leaf at `path` from `root_ref` on `host`.
pub async fn read_dag_leaf_with_cancel(
    host: &Host,
    root_ref: &ObjectRef,
    path: &[Vec<u8>],
    cancel: CancellationToken,
) -> Result<DagLeafReadOutcome, DagTraversalError<DagNodeNavError>> {
    let outcome = host
        .resolve_dag_node_path_with_cancel(root_ref, path, cancel)
        .await?;
    extract_leaf_outcome(outcome.path_cids, outcome.value, outcome.telemetry)
}

/// Resolve and CID-verify a leaf at `path` opened via `envelope_cid` on `host`.
pub async fn read_dag_leaf_via_envelope_with_cancel(
    host: &Host,
    envelope_cid: &Cid,
    resolver: &dyn AccessGrantResolver,
    path: &[Vec<u8>],
    cancel: CancellationToken,
) -> Result<DagLeafReadOutcome, DagTraversalError<DagNodeNavError>> {
    let outcome = host
        .resolve_dag_node_path_via_envelope_with_cancel(envelope_cid, resolver, path, cancel)
        .await?;
    extract_leaf_outcome(outcome.path_cids, outcome.value, outcome.telemetry)
}

fn extract_leaf_outcome(
    visited_cids: Vec<Cid>,
    target: DagNode,
    telemetry: ReadTelemetry,
) -> Result<DagLeafReadOutcome, DagTraversalError<DagNodeNavError>> {
    let root_cid = visited_cids
        .first()
        .expect("resolved path must include root CID")
        .clone();
    let leaf_cid = visited_cids
        .last()
        .expect("resolved path must include target CID")
        .clone();
    let depth = visited_cids.len().saturating_sub(1);
    match target {
        DagNode::Leaf(bytes) => Ok(DagLeafReadOutcome {
            root_cid,
            leaf_cid,
            bytes,
            telemetry,
        }),
        DagNode::Branch(_) => Err(DagTraversalError::Callback {
            depth,
            cid: leaf_cid,
            error: DagNodeNavError::UnexpectedBranch,
            telemetry,
        }),
    }
}
