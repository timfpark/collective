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

/// Convert a branch-digit `prefix` into its dense horizontal node index at
/// `level = prefix.len()`.
#[must_use]
pub fn dag_prefix_node_index(prefix: &[usize], fan_out: usize) -> usize {
    let mut idx = 0usize;
    for &digit in prefix {
        idx = idx.saturating_mul(fan_out).saturating_add(digit);
    }
    idx
}

/// Return the number of existing nodes at `level` (`0..=depth`) in a synthetic
/// DAG of `(depth, fan_out, leaf_count)`.
#[must_use]
pub fn dag_level_node_count(
    level: usize,
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
) -> usize {
    if level == 0 {
        return 1;
    }
    if level >= depth {
        return leaf_count;
    }
    let mut span: u128 = 1;
    for _ in level..depth {
        span = span.saturating_mul(fan_out as u128);
    }
    (leaf_count as u128).div_ceil(span) as usize
}

/// Concrete resolved intra-edition DAG sharing plan mapping target subtree
/// slots (`level -> target_node_idx -> source_node_idx`) and target leaf slots
/// (`target_leaf_idx -> source_leaf_idx`) to their canonical cross-branch
/// source objects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedDagSharing {
    pub subtree_aliases_by_level: BTreeMap<usize, BTreeMap<usize, usize>>,
    pub leaf_aliases: BTreeMap<usize, usize>,
}

impl ResolvedDagSharing {
    /// Return `true` if `node_idx` at `level` lies strictly beneath a target
    /// subtree alias at some ancestor level `< level`.
    #[must_use]
    pub fn is_under_subtree_target(&self, level: usize, node_idx: usize, fan_out: usize) -> bool {
        let mut ancestor_idx = node_idx;
        for ancestor_level in (1..level).rev() {
            ancestor_idx /= fan_out;
            if let Some(level_map) = self.subtree_aliases_by_level.get(&ancestor_level)
                && level_map.contains_key(&ancestor_idx)
            {
                return true;
            }
        }
        false
    }

    /// Return the canonical source node index if `node_idx` is a shared
    /// subtree target at `level`.
    #[must_use]
    pub fn subtree_source(&self, level: usize, node_idx: usize) -> Option<usize> {
        self.subtree_aliases_by_level
            .get(&level)
            .and_then(|m| m.get(&node_idx).copied())
    }

    /// Return the canonical source leaf index if `leaf_idx` is an explicit or
    /// parameterized shared leaf target.
    #[must_use]
    pub fn leaf_source(&self, leaf_idx: usize) -> Option<usize> {
        self.leaf_aliases.get(&leaf_idx).copied()
    }

    /// Resolve any logical `leaf_idx` in `0..leaf_count` top-down through
    /// subtree aliases and leaf aliases to the exact canonical leaf index
    /// whose `ObjectRef` and payload bytes occupy that logical path.
    #[must_use]
    pub fn canonical_leaf_index(&self, leaf_idx: usize, depth: usize, fan_out: usize) -> usize {
        let mut cur = leaf_idx;
        for (&level, level_map) in &self.subtree_aliases_by_level {
            let mut span = 1usize;
            for _ in level..depth {
                span = span.saturating_mul(fan_out);
            }
            let node_idx = cur / span;
            if let Some(&src_node_idx) = level_map.get(&node_idx) {
                cur = src_node_idx * span + (cur % span);
            }
        }
        if let Some(&src_leaf) = self.leaf_aliases.get(&cur) {
            cur = src_leaf;
        }
        cur
    }
}

/// Tracks canonical parent-branch child-ID tuples in unencrypted `public` mode
/// so parameterized sharing never makes two distinct canonical branches encode
/// identical `DagNode::Branch` bytes and collapse to the same `Cid`.
struct PublicBranchTupleGuard {
    parent_tuples: BTreeMap<usize, Vec<usize>>,
    used_tuples: BTreeSet<Vec<usize>>,
}

impl PublicBranchTupleGuard {
    fn for_child_level(
        child_level: usize,
        spec: &DagSpec,
        resolved: &ResolvedDagSharing,
        existing_child_aliases: &BTreeMap<usize, usize>,
    ) -> Self {
        let parent_level = child_level - 1;
        let parent_count =
            dag_level_node_count(parent_level, spec.depth, spec.fan_out, spec.leaf_count);
        let child_count =
            dag_level_node_count(child_level, spec.depth, spec.fan_out, spec.leaf_count);
        let mut parent_tuples = BTreeMap::new();
        let mut used_tuples = BTreeSet::new();

        for parent_idx in 0..parent_count {
            if resolved.is_under_subtree_target(parent_level, parent_idx, spec.fan_out)
                || resolved.subtree_source(parent_level, parent_idx).is_some()
            {
                continue;
            }
            let start = parent_idx * spec.fan_out;
            let end = (start + spec.fan_out).min(child_count);
            let tuple: Vec<usize> = (start..end)
                .map(|c| existing_child_aliases.get(&c).copied().unwrap_or(c))
                .collect();
            used_tuples.insert(tuple.clone());
            parent_tuples.insert(parent_idx, tuple);
        }

        Self {
            parent_tuples,
            used_tuples,
        }
    }

    fn would_collapse(&self, cand: usize, src: usize, fan_out: usize) -> bool {
        let cand_parent = cand / fan_out;
        let cand_slot = cand % fan_out;
        let Some(base) = self.parent_tuples.get(&cand_parent) else {
            return false;
        };
        let mut updated = base.clone();
        updated[cand_slot] = src;
        self.used_tuples.contains(&updated)
    }

    fn commit(&mut self, cand: usize, src: usize, fan_out: usize) {
        let cand_parent = cand / fan_out;
        let cand_slot = cand % fan_out;
        if let Some(tuple) = self.parent_tuples.get_mut(&cand_parent) {
            self.used_tuples.remove(tuple);
            tuple[cand_slot] = src;
            self.used_tuples.insert(tuple.clone());
        }
    }
}

fn assign_parameterized_cross_branch_aliases(
    eligible: &[usize],
    fan_out: usize,
    share_bps: u64,
    max_fan_in: usize,
    mut public_guard: Option<PublicBranchTupleGuard>,
    rng: &mut ChaCha20Rng,
) -> BTreeMap<usize, usize> {
    if eligible.len() < 2 || share_bps == 0 || max_fan_in < 2 {
        return BTreeMap::new();
    }
    let desired = ((((eligible.len() as u128) * u128::from(share_bps) + 5_000) / 10_000) as usize)
        .clamp(1, eligible.len().saturating_sub(1));
    let min_sources = eligible.len().saturating_sub(desired).max(1);

    let mut order = eligible.to_vec();
    for i in (1..order.len()).rev() {
        let j = rng.gen_range_usize(0, i + 1);
        order.swap(i, j);
    }

    struct SourceBucket {
        source_idx: usize,
        used_parents: BTreeSet<usize>,
    }

    let mut sources: Vec<SourceBucket> = Vec::with_capacity(min_sources);
    for &node_idx in &order[..min_sources] {
        let mut used_parents = BTreeSet::new();
        used_parents.insert(node_idx / fan_out);
        sources.push(SourceBucket {
            source_idx: node_idx,
            used_parents,
        });
    }

    let mut aliases = BTreeMap::new();
    for &cand in &order[min_sources..] {
        let cand_parent = cand / fan_out;
        let mut best_load = usize::MAX;
        let mut compatible = Vec::new();
        for (s_pos, bucket) in sources.iter().enumerate() {
            let load = bucket.used_parents.len();
            if load < max_fan_in
                && !bucket.used_parents.contains(&cand_parent)
                && !public_guard
                    .as_ref()
                    .is_some_and(|g| g.would_collapse(cand, bucket.source_idx, fan_out))
            {
                match load.cmp(&best_load) {
                    std::cmp::Ordering::Less => {
                        best_load = load;
                        compatible.clear();
                        compatible.push(s_pos);
                    }
                    std::cmp::Ordering::Equal => {
                        compatible.push(s_pos);
                    }
                    std::cmp::Ordering::Greater => {}
                }
            }
        }

        if aliases.len() < desired && !compatible.is_empty() {
            let pick = compatible[rng.gen_range_usize(0, compatible.len())];
            let chosen_src = sources[pick].source_idx;
            sources[pick].used_parents.insert(cand_parent);
            if let Some(guard) = public_guard.as_mut() {
                guard.commit(cand, chosen_src, fan_out);
            }
            aliases.insert(cand, chosen_src);
        } else {
            let mut used_parents = BTreeSet::new();
            used_parents.insert(cand_parent);
            sources.push(SourceBucket {
                source_idx: cand,
                used_parents,
            });
        }
    }

    aliases
}

/// Deterministically resolve explicit and seeded parameterized sharing rules
/// from `spec` into a concrete acyclic [`ResolvedDagSharing`] plan.
#[must_use]
pub fn resolve_dag_sharing(
    spec: &DagSpec,
    mut sharing_rng: Option<&mut ChaCha20Rng>,
) -> ResolvedDagSharing {
    let Some(sharing) = &spec.sharing else {
        return ResolvedDagSharing::default();
    };

    let mut resolved = ResolvedDagSharing::default();
    let mut explicit_subtree_ranges: Vec<(usize, usize)> = Vec::new();
    let mut explicit_leaf_set: BTreeSet<usize> = BTreeSet::new();

    for rule in &sharing.shared_subtrees {
        let level = rule.source.len();
        let src_idx = dag_prefix_node_index(&rule.source, spec.fan_out);
        let mut span = 1usize;
        for _ in level..spec.depth {
            span = span.saturating_mul(spec.fan_out);
        }
        explicit_subtree_ranges.push((src_idx * span, (src_idx + 1) * span));
        let level_map = resolved.subtree_aliases_by_level.entry(level).or_default();
        for target in &rule.targets {
            let tgt_idx = dag_prefix_node_index(target, spec.fan_out);
            explicit_subtree_ranges.push((tgt_idx * span, (tgt_idx + 1) * span));
            level_map.insert(tgt_idx, src_idx);
        }
    }

    for rule in &sharing.shared_leaves {
        explicit_leaf_set.insert(rule.source);
        for &target in &rule.targets {
            explicit_leaf_set.insert(target);
            resolved.leaf_aliases.insert(target, rule.source);
        }
    }

    if sharing.subtree_share_bps > 0 {
        let rng = sharing_rng
            .as_deref_mut()
            .expect("parameterized subtree sharing requires sharing_rng");
        let level = sharing
            .subtree_depth
            .unwrap_or_else(|| spec.depth.saturating_sub(1));
        let mut full_span = 1usize;
        for _ in level..spec.depth {
            full_span = full_span.saturating_mul(spec.fan_out);
        }
        let total_full_nodes = spec.leaf_count / full_span;
        let mut eligible_subtrees = Vec::new();
        for node_idx in 0..total_full_nodes {
            let range = (node_idx * full_span, (node_idx + 1) * full_span);
            let overlaps_sub = explicit_subtree_ranges
                .iter()
                .any(|&(s, e)| range.0 < e && s < range.1);
            let overlaps_leaf = explicit_leaf_set
                .iter()
                .any(|&l| l >= range.0 && l < range.1);
            if !overlaps_sub && !overlaps_leaf {
                eligible_subtrees.push(node_idx);
            }
        }
        let public_guard = (spec.publish_mode == FixturePublishMode::Public).then(|| {
            let existing = resolved
                .subtree_aliases_by_level
                .get(&level)
                .cloned()
                .unwrap_or_default();
            PublicBranchTupleGuard::for_child_level(level, spec, &resolved, &existing)
        });
        let param_sub = assign_parameterized_cross_branch_aliases(
            &eligible_subtrees,
            spec.fan_out,
            sharing.subtree_share_bps,
            sharing.max_fan_in,
            public_guard,
            rng,
        );
        let level_map = resolved.subtree_aliases_by_level.entry(level).or_default();
        for (tgt, src) in param_sub {
            level_map.insert(tgt, src);
        }
    }

    if sharing.leaf_share_bps > 0 {
        let rng = sharing_rng.expect("parameterized leaf sharing requires sharing_rng");
        let mut eligible_leaves = Vec::new();
        for leaf_idx in 0..spec.leaf_count {
            if explicit_leaf_set.contains(&leaf_idx) {
                continue;
            }
            if resolved.is_under_subtree_target(spec.depth, leaf_idx, spec.fan_out) {
                continue;
            }
            eligible_leaves.push(leaf_idx);
        }
        let public_guard = (spec.publish_mode == FixturePublishMode::Public).then(|| {
            PublicBranchTupleGuard::for_child_level(
                spec.depth,
                spec,
                &resolved,
                &resolved.leaf_aliases,
            )
        });
        let param_leaves = assign_parameterized_cross_branch_aliases(
            &eligible_leaves,
            spec.fan_out,
            sharing.leaf_share_bps,
            sharing.max_fan_in,
            public_guard,
            rng,
        );
        for (tgt, src) in param_leaves {
            resolved.leaf_aliases.insert(tgt, src);
        }
    }

    resolved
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
///
/// When `spec.sharing` is `None`, builds a strict unshared tree preserving
/// exact Stage 1/Stage 2 RNG draw order and CIDs. When `spec.sharing` is
/// `Some(_)`, builds an acyclic shared Merkle DAG where multiple distinct
/// parent branches reference the exact same leaf and/or interior subtree
/// [`ObjectRef`] (including identical `Cid` and `ObjectKey` in keyed modes)
/// without emitting unreachable orphan objects.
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

    let (all_objects, member_cids, root_ref, leaf_paths, leaf_refs, leaf_payloads) =
        if let Some(sharing) = &spec.sharing {
            let resolved = if sharing.uses_rng() {
                let mut sharing_rng = size_rng.derive_substream("dag-sharing-gen");
                resolve_dag_sharing(spec, Some(&mut sharing_rng))
            } else {
                resolve_dag_sharing(spec, None)
            };
            build_shared_synthetic_dag(host, spec, size_rng, encryption, &resolved)?
        } else {
            build_unshared_synthetic_dag(host, spec, size_rng, encryption)?
        };

    let mut publish_opts = PublishOptions::new().with_pin_roots(spec.pin_published_roots);
    if let Some(env) = access_envelope {
        publish_opts = publish_opts.with_access_envelope(env);
    }

    let published = host
        .publish_dag(all_objects, root_ref, &publish_opts)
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

type BuiltSyntheticDagParts = (
    Vec<EncodedObject>,
    BTreeSet<Cid>,
    ObjectRef,
    Vec<Vec<Vec<u8>>>,
    Vec<ObjectRef>,
    Vec<Vec<u8>>,
);

fn draw_leaf_len(spec: &DagSpec, size_rng: &mut ChaCha20Rng) -> usize {
    if spec.min_leaf_bytes == spec.max_leaf_bytes {
        spec.min_leaf_bytes
    } else {
        let span = (spec.max_leaf_bytes - spec.min_leaf_bytes) as u64;
        spec.min_leaf_bytes + (size_rng.gen_range_u64(0, span + 1) as usize)
    }
}

fn build_unshared_synthetic_dag(
    host: &Host,
    spec: &DagSpec,
    size_rng: &mut ChaCha20Rng,
    encryption: ObjectEncryption,
) -> Result<BuiltSyntheticDagParts, PublishError> {
    let mut all_objects: Vec<EncodedObject> = Vec::new();
    let mut member_cids = BTreeSet::new();
    let mut leaf_paths = Vec::with_capacity(spec.leaf_count);
    let mut leaf_refs = Vec::with_capacity(spec.leaf_count);
    let mut leaf_payloads = Vec::with_capacity(spec.leaf_count);

    for leaf_idx in 0..spec.leaf_count {
        let leaf_len = draw_leaf_len(spec, size_rng);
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

    Ok((
        all_objects,
        member_cids,
        root_ref,
        leaf_paths,
        leaf_refs,
        leaf_payloads,
    ))
}

fn build_shared_synthetic_dag(
    host: &Host,
    spec: &DagSpec,
    size_rng: &mut ChaCha20Rng,
    encryption: ObjectEncryption,
    resolved: &ResolvedDagSharing,
) -> Result<BuiltSyntheticDagParts, PublishError> {
    let mut all_objects: Vec<EncodedObject> = Vec::new();
    let mut member_cids = BTreeSet::new();

    // 1. Encode only canonical leaf objects (skipping leaves beneath target
    //    subtrees and leaf alias targets so zero dead orphan objects are created).
    let mut canonical_leaf_refs: Vec<Option<ObjectRef>> = vec![None; spec.leaf_count];
    let mut canonical_leaf_payloads: Vec<Option<Vec<u8>>> = vec![None; spec.leaf_count];
    for leaf_idx in 0..spec.leaf_count {
        if resolved.is_under_subtree_target(spec.depth, leaf_idx, spec.fan_out)
            || resolved.leaf_source(leaf_idx).is_some()
        {
            continue;
        }
        let leaf_len = draw_leaf_len(spec, size_rng);
        let payload = generate_dag_leaf_payload(leaf_idx, 0, leaf_len);
        let (encoded, leaf_ref) = host.encode_dag_node(
            &DagNode::Leaf(payload.clone()),
            spec.leaf_compression,
            encryption,
        )?;
        member_cids.insert(leaf_ref.cid().clone());
        all_objects.push(encoded);
        canonical_leaf_refs[leaf_idx] = Some(leaf_ref);
        canonical_leaf_payloads[leaf_idx] = Some(payload);
    }

    // Populate direct leaf alias slots (outside target subtrees) with their
    // canonical source's exact ObjectRef (same Cid and ObjectKey in keyed modes).
    let mut child_refs = canonical_leaf_refs.clone();
    for (&target_leaf, &source_leaf) in &resolved.leaf_aliases {
        if !resolved.is_under_subtree_target(spec.depth, target_leaf, spec.fan_out) {
            let src_ref = canonical_leaf_refs[source_leaf]
                .clone()
                .expect("canonical source leaf must be encoded");
            child_refs[target_leaf] = Some(src_ref);
        }
    }

    // 2. Build interior branch levels bottom-up from depth - 1 down to root (0).
    for level in (0..spec.depth).rev() {
        let level_count = dag_level_node_count(level, spec.depth, spec.fan_out, spec.leaf_count);
        let child_count = child_refs.len();
        let mut next_refs: Vec<Option<ObjectRef>> = vec![None; level_count];

        for (node_idx, slot) in next_refs.iter_mut().enumerate() {
            if resolved.is_under_subtree_target(level, node_idx, spec.fan_out)
                || resolved.subtree_source(level, node_idx).is_some()
            {
                continue;
            }
            let child_start = node_idx * spec.fan_out;
            let child_end = (child_start + spec.fan_out).min(child_count);
            let mut children = BTreeMap::new();
            for (digit, child_slot) in child_refs[child_start..child_end].iter().enumerate() {
                let child_ref = child_slot
                    .clone()
                    .expect("canonical branch child must be resolved");
                children.insert(dag_branch_key(digit), child_ref);
            }
            // ADR 0010 writer default: compression = none on interior metadata
            // objects carrying capabilities.
            let (encoded, branch_ref) = host.encode_dag_node(
                &DagNode::Branch(children),
                CompressionCodec::NONE,
                encryption,
            )?;
            member_cids.insert(branch_ref.cid().clone());
            all_objects.push(encoded);
            *slot = Some(branch_ref);
        }

        if let Some(level_aliases) = resolved.subtree_aliases_by_level.get(&level) {
            for (&target_idx, &source_idx) in level_aliases {
                if !resolved.is_under_subtree_target(level, target_idx, spec.fan_out) {
                    let src_ref = next_refs[source_idx]
                        .clone()
                        .expect("canonical source subtree must be encoded");
                    next_refs[target_idx] = Some(src_ref);
                }
            }
        }

        child_refs = next_refs;
    }

    assert_eq!(
        child_refs.len(),
        1,
        "shared synthetic DAG must converge to one root"
    );
    let root_ref = child_refs
        .pop()
        .flatten()
        .expect("shared synthetic DAG root must exist");

    // 3. Materialize per-occurrence logical paths, resolved leaf ObjectRefs,
    //    and plaintext payloads for every logical leaf occurrence `0..leaf_count`.
    let mut leaf_paths = Vec::with_capacity(spec.leaf_count);
    let mut leaf_refs = Vec::with_capacity(spec.leaf_count);
    let mut leaf_payloads = Vec::with_capacity(spec.leaf_count);
    for leaf_idx in 0..spec.leaf_count {
        let canonical_idx = resolved.canonical_leaf_index(leaf_idx, spec.depth, spec.fan_out);
        let leaf_ref = canonical_leaf_refs[canonical_idx]
            .clone()
            .expect("canonical leaf ref must exist");
        let payload = canonical_leaf_payloads[canonical_idx]
            .clone()
            .expect("canonical leaf payload must exist");
        leaf_paths.push(dag_leaf_path(leaf_idx, spec.depth, spec.fan_out));
        leaf_refs.push(leaf_ref);
        leaf_payloads.push(payload);
    }

    Ok((
        all_objects,
        member_cids,
        root_ref,
        leaf_paths,
        leaf_refs,
        leaf_payloads,
    ))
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
