//! Local partition experiments against real CID-verified envelope bytes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{
    AccessEnvelope, AccessSlot, Cid, Commit, CommitBounds, CommitParentRef, CompressionCodec,
    EnvelopeVersion, FormatPolicy, HistoryIndex, ObjectBounds, ObjectEnvelope, ObjectError,
    ObjectKey, ObjectRef, ShardBoundKind, ShardBounds, ShardError, ShardLayout, ShardSplitRule,
    WriteEncryption, canonicalize_links, decode_envelope, encode_access_envelope_object,
    encode_commit_object, encode_envelope, encode_history_index_object,
};
use collective_storage::shard_index::{HintKind, IndexLayout, ShardIndex};
use collective_storage::{
    CompletenessError, CutHeuristic, EditionCoverageError, FnRawObjectLookup, LocalStoreError,
    Partition, PartitionConfig, PartitionError, RootPolicy, partition_dag, verify_edition_coverage,
    verify_edition_coverage_with_layout, verify_implicit_coverage,
    verify_shard_inventory_with_layout, verify_shard_link_graph,
    verify_shard_link_graph_with_layout, verify_shard_structural,
    verify_shard_structural_with_layout,
};

type Objects = BTreeMap<Cid, Vec<u8>>;
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const SMALL: ShardLayout = ShardLayout {
    leaf_capacity: 4,
    internal_fanout: 3,
    single_leaf_max_entries: 2,
    split_rule: ShardSplitRule::GreedyLeftPacked,
};

fn put(objects: &mut Objects, raw: Vec<u8>) -> Cid {
    let cid = Cid::from_draft_sha256(&raw);
    objects.insert(cid.clone(), raw);
    cid
}

fn node(objects: &mut Objects, children: impl IntoIterator<Item = Cid>, size: usize) -> Cid {
    let envelope = ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        canonicalize_links(children),
        (objects.len() as u64).to_be_bytes().to_vec(),
    )
    .unwrap();
    let mut raw = encode_envelope(&envelope);
    assert!(raw.len() <= size);
    raw.resize(size, 0xfe);
    put(objects, raw)
}

fn tree(leaves: usize, width: usize, leaf_bytes: usize) -> (Cid, Objects) {
    let mut objects = Objects::new();
    let mut level: Vec<_> = (0..leaves)
        .map(|_| node(&mut objects, [], leaf_bytes))
        .collect();
    while level.len() > 1 {
        level = level
            .chunks(width)
            .map(|group| node(&mut objects, group.iter().cloned(), 256))
            .collect();
    }
    (level.remove(0), objects)
}

fn deep_chain(tag: u8) -> (Cid, Objects) {
    let mut objects = Objects::new();
    let leaf = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![], vec![tag; 126]).unwrap();
    let mut root = put(&mut objects, encode_envelope(&leaf));
    for _ in 0..1024 {
        root = node(&mut objects, [root], 128);
    }
    (root, objects)
}

fn wide() -> (Cid, Objects) {
    let mut objects = Objects::new();
    let mut leaves: Vec<_> = (0..130).map(|_| node(&mut objects, [], 48)).collect();
    let raw = objects.remove(&leaves[0]).unwrap();
    leaves[0] = Cid::from_draft_sha512(&raw);
    objects.insert(leaves[0].clone(), raw);
    let root = node(&mut objects, leaves, 8192);
    (root, objects)
}

fn diamonds() -> (Cid, Objects) {
    let mut objects = Objects::new();
    let leaves: Vec<_> = (0..12).map(|_| node(&mut objects, [], 128)).collect();
    let shared: Vec<_> = (0..12)
        .map(|i| {
            node(
                &mut objects,
                [leaves[i].clone(), leaves[(i + 1) % 12].clone()],
                128,
            )
        })
        .collect();
    let branches: Vec<_> = (0..24)
        .map(|i| {
            let private = node(&mut objects, [], 256);
            node(
                &mut objects,
                [
                    private,
                    shared[i % 12].clone(),
                    shared[(i + 3) % 12].clone(),
                    leaves[0].clone(),
                ],
                256,
            )
        })
        .collect();
    let root = node(&mut objects, branches, 1024);
    (root, objects)
}

fn audit(partition: &Partition, root: &Cid, objects: &Objects, config: PartitionConfig) {
    let cuts = partition.cuts();
    let headers = cuts.iter().map(|cut| cut.shard.descriptor());
    let coverage = if config.layout == ShardLayout::DRAFT_V1 {
        verify_edition_coverage(root, headers).unwrap()
    } else {
        verify_edition_coverage_with_layout(
            root,
            headers,
            &config.shard_bounds,
            DRAFT,
            config.layout,
        )
        .unwrap()
    };
    assert_eq!(coverage.topological_order.len(), cuts.len());
    assert_eq!(&coverage, partition.coverage());
    let implicit = verify_implicit_coverage(root, cuts.iter().map(|cut| &cut.implicit)).unwrap();
    assert_eq!(implicit, coverage);
    let mut all = BTreeSet::new();
    for cut in cuts {
        let descriptor = cut.shard.descriptor();
        assert!(descriptor.total_bytes() <= config.max_bytes);
        assert!(descriptor.entry_roots().len() <= config.shard_bounds.max_entry_roots);
        if config.root_policy == RootPolicy::Single {
            assert_eq!(descriptor.entry_roots().len(), 1);
        }
        let report = verify_shard_structural_with_layout(
            descriptor,
            cut.shard.manifest().pages(),
            objects,
            &config.shard_bounds,
            &config.object_bounds,
            DRAFT,
            config.layout,
        )
        .unwrap();
        assert!(report.is_structurally_complete());
        assert_eq!(report.inventory.verified_objects(), &cut.owned);
        assert_eq!(descriptor.entry_roots(), cut.implicit.entry_roots());
        assert_eq!(descriptor.stop_boundaries(), cut.implicit.stop_boundaries());
        let local = FnRawObjectLookup(|cid: &Cid| {
            assert!(cut.owned.contains(cid), "crossed a stop boundary");
            Ok(objects.get(cid).cloned())
        });
        let walked = cut.implicit.resolve(&local, &config.object_bounds).unwrap();
        assert_eq!(walked, report.reachable_present);
        all.extend(walked);
    }
    assert!(all.iter().eq(objects.keys()));
}

#[test]
fn every_variant_replays_and_passes_both_audits_across_graph_shapes() {
    let sizes = PartitionConfig::new(512, 2048, 8192);
    for ((root, objects), sizes) in [
        (tree(64, 4, 256), sizes),
        (wide(), sizes),
        (deep_chain(0), sizes),
        (tree(64, 4, 4096), PartitionConfig::new(8192, 65536, 131072)),
        (diamonds(), sizes),
    ] {
        for root_policy in [RootPolicy::Single, RootPolicy::PackSiblings] {
            for layout in [
                ShardLayout::DRAFT_V1,
                SMALL,
                ShardLayout {
                    split_rule: ShardSplitRule::Balanced,
                    ..SMALL
                },
            ] {
                for heuristic in [CutHeuristic::SubtreeWeight, CutHeuristic::ContentDefined] {
                    let config = PartitionConfig {
                        heuristic,
                        root_policy,
                        layout,
                        max_overlap_bytes: 512,
                        shard_bounds: ShardBounds {
                            max_entry_roots: 5,
                            ..ShardBounds::DRAFT_DEFAULT
                        },
                        ..sizes
                    };
                    let result = partition_dag(&root, &objects, config).unwrap();
                    let replay = partition_dag(&root, &objects, config).unwrap();
                    assert_eq!(result, replay);
                    audit(&result, &root, &objects, config);
                }
            }
        }
    }
}

#[test]
fn equal_weight_paths_have_content_sensitive_anchors_only_in_content_defined_mode() {
    let sizes = |tag, heuristic| {
        let (root, objects) = deep_chain(tag);
        let config = PartitionConfig {
            heuristic,
            ..PartitionConfig::new(512, 2048, 8192)
        };
        let partition = partition_dag(&root, &objects, config).unwrap();
        let mut sizes: Vec<_> = partition
            .cuts()
            .iter()
            .map(|cut| cut.shard.descriptor().total_bytes())
            .collect();
        sizes.sort_unstable();
        sizes
    };
    assert_eq!(
        sizes(0, CutHeuristic::SubtreeWeight),
        sizes(1, CutHeuristic::SubtreeWeight)
    );
    assert_ne!(
        sizes(0, CutHeuristic::ContentDefined),
        sizes(1, CutHeuristic::ContentDefined)
    );
}

#[test]
fn minimum_avoids_stranding_tiny_branches_unless_a_hard_limit_requires_it() {
    let mut objects = Objects::new();
    let a = node(&mut objects, [], 128);
    let b = node(&mut objects, [], 128);
    let root = node(&mut objects, [a, b], 512);
    for heuristic in [CutHeuristic::SubtreeWeight, CutHeuristic::ContentDefined] {
        let sizes = PartitionConfig {
            heuristic,
            layout: SMALL,
            ..PartitionConfig::new(512, 512, 1024)
        };
        let whole = partition_dag(&root, &objects, sizes).unwrap();
        assert_eq!(whole.cuts().len(), 1);
        for limits in [
            PartitionConfig {
                max_bytes: 640,
                ..sizes
            },
            PartitionConfig {
                shard_bounds: ShardBounds {
                    max_manifest_pages: 1,
                    ..sizes.shard_bounds
                },
                ..sizes
            },
        ] {
            let split = partition_dag(&root, &objects, limits).unwrap();
            assert_eq!(split.cuts().len(), 2);
            audit(&split, &root, &objects, limits);
        }
    }
}

#[test]
fn implicit_framing_counts_both_lists_including_wide_counts_and_mixed_cids() {
    let (root, objects) = wide();
    let config = PartitionConfig {
        root_policy: RootPolicy::PackSiblings,
        ..PartitionConfig::new(1, 8192, 8192)
    };
    let result = partition_dag(&root, &objects, config).unwrap();
    assert_eq!(result.cuts().len(), 2);
    let top = &result.cuts()[result.coverage().root_shard_indices[0]].implicit;
    let pack = &result
        .cuts()
        .iter()
        .find(|c| c.owned.len() == 130)
        .unwrap()
        .implicit;
    let mut children = vec![0x82, 0x01]; // minimal unsigned LEB128(130)
    for cid in objects.keys().filter(|cid| *cid != &root) {
        children.extend_from_slice(cid.as_canonical_bytes());
    }
    let top_bytes = [&[1u8][..], root.as_canonical_bytes(), &children].concat();
    let pack_bytes = [children.as_slice(), &[0]].concat();
    assert_eq!(top.descriptor_bytes(), top_bytes);
    assert_eq!(pack.descriptor_bytes(), pack_bytes);
    assert_eq!(
        result.implicit_descriptor_bytes(),
        top_bytes.len() + pack_bytes.len()
    );
    assert!(matches!(
        verify_implicit_coverage(&root, [top]),
        Err(EditionCoverageError::MissingBoundaryHandoffs { .. })
    ));
    assert!(matches!(
        verify_implicit_coverage(&root, [pack]),
        Err(EditionCoverageError::MissingEditionRoot { .. })
    ));
}

#[test]
fn shared_subtree_thresholds_control_overlap_and_packing_charges_only_distinct_bytes() {
    let mut objects = Objects::new();
    let leaf = node(&mut objects, [], 128);
    let shared = node(&mut objects, [leaf.clone()], 128);
    let left = node(&mut objects, [shared.clone()], 384);
    let right = node(&mut objects, [shared.clone()], 384);
    let root = node(&mut objects, [left, right], 1024);
    let config = PartitionConfig {
        max_overlap_bytes: 256,
        max_overlap_parents: 2,
        ..PartitionConfig::new(256, 1024, 1024)
    };
    let overlap = partition_dag(&root, &objects, config).unwrap();
    audit(&overlap, &root, &objects, config);
    assert_eq!(
        overlap
            .cuts()
            .iter()
            .filter(|c| c.owned.contains(&shared))
            .count(),
        2
    );
    assert_eq!(
        overlap
            .cuts()
            .iter()
            .filter(|c| c.owned.contains(&leaf))
            .count(),
        2
    );
    let packed = PartitionConfig {
        root_policy: RootPolicy::PackSiblings,
        ..config
    };
    let result = partition_dag(&root, &objects, packed).unwrap();
    audit(&result, &root, &objects, packed);
    let siblings = result
        .cuts()
        .iter()
        .find(|c| c.implicit.entry_roots().len() == 2)
        .unwrap();
    assert_eq!(siblings.shard.descriptor().total_bytes(), 1024);
    assert_eq!(siblings.owned.len(), 4);

    for split in [
        PartitionConfig {
            max_overlap_bytes: 255,
            ..config
        },
        PartitionConfig {
            max_overlap_parents: 1,
            ..config
        },
    ] {
        let result = partition_dag(&root, &objects, split).unwrap();
        audit(&result, &root, &objects, split);
        assert_eq!(
            result
                .cuts()
                .iter()
                .filter(|c| c.implicit.stop_boundaries().contains(&shared))
                .count(),
            2
        );
        let owners: Vec<_> = result
            .cuts()
            .iter()
            .filter(|c| c.owned.contains(&shared))
            .collect();
        assert_eq!(owners.len(), 1);
        assert_eq!(
            owners[0].implicit.entry_roots(),
            std::slice::from_ref(&shared)
        );
        assert_eq!(
            owners[0].owned,
            BTreeSet::from([shared.clone(), leaf.clone()])
        );
    }
}

fn assert_reused(old: &Partition, new: &Partition, retired: &[Cid]) {
    let mut expected = BTreeSet::new();
    for cut in old
        .cuts()
        .iter()
        .filter(|cut| retired.iter().all(|cid| !cut.owned.contains(cid)))
    {
        let id = cut.shard.shard_id();
        let next = new
            .cuts()
            .iter()
            .find(|other| other.shard.shard_id() == id)
            .unwrap();
        assert!(Arc::ptr_eq(cut, next), "untouched cut was rebuilt");
        assert_eq!(cut.shard.descriptor_bytes(), next.shard.descriptor_bytes());
        assert_eq!(cut.shard.manifest().pages(), next.shard.manifest().pages());
        expected.insert(id.clone());
    }
    assert!(!expected.is_empty());
    assert_eq!(&expected, new.reused_shard_ids());
}

#[test]
fn in_place_and_prepend_insert_only_need_new_path_bytes_and_preserve_unaffected_packs() {
    let mut objects = Objects::new();
    let mut branches = Vec::new();
    let mut leaves = Vec::new();
    for _ in 0..8 {
        leaves = (0..5).map(|_| node(&mut objects, [], 256)).collect();
        branches.push(node(&mut objects, leaves.iter().cloned(), 256));
    }
    let root = node(&mut objects, branches.iter().cloned(), 8192);
    let retired = [root.clone(), branches.pop().unwrap(), leaves.pop().unwrap()];
    for heuristic in [CutHeuristic::SubtreeWeight, CutHeuristic::ContentDefined] {
        for root_policy in [RootPolicy::Single, RootPolicy::PackSiblings] {
            let config = PartitionConfig {
                heuristic,
                root_policy,
                layout: SMALL,
                shard_bounds: ShardBounds {
                    max_entry_roots: 2,
                    ..ShardBounds::DRAFT_DEFAULT
                },
                ..PartitionConfig::new(1600, 4096, 8192)
            };
            let old = partition_dag(&root, &objects, config).unwrap();
            assert!(old.cuts().iter().any(|c| c.shard.manifest().depth() > 0));
            if root_policy == RootPolicy::PackSiblings {
                assert!(
                    old.cuts()
                        .iter()
                        .any(|c| c.implicit.entry_roots().len() == 2)
                );
            }
            for prepend in [false, true] {
                let mut changes = Objects::new();
                let mut raw = objects[&retired[2]].clone();
                if prepend {
                    // The unlinked leaf's envelope prefix is version || zero links.
                    raw.splice(2..2, [0x7a; 257]);
                } else {
                    raw[100] ^= 1;
                }
                let leaf = put(&mut changes, raw);
                let branch = node(&mut changes, leaves.iter().cloned().chain([leaf]), 256);
                let next_root = node(&mut changes, branches.iter().cloned().chain([branch]), 8192);
                let next = old.repartition(&next_root, &changes).unwrap();
                assert_eq!(next, old.repartition(&next_root, &changes).unwrap());
                assert_reused(&old, &next, &retired);
                let mut live = objects.clone();
                for cid in &retired {
                    live.remove(cid);
                }
                live.extend(changes);
                audit(&next, &next_root, &live, config);
            }
        }
    }
}

#[test]
fn new_sharing_reopens_an_old_cut_when_its_interior_must_become_dedicated() {
    let mut objects = Objects::new();
    let shared = node(&mut objects, [], 128);
    let left = node(&mut objects, [shared.clone()], 384);
    let right = node(&mut objects, [], 384);
    let root = node(&mut objects, [left.clone(), right.clone()], 1024);
    let config = PartitionConfig::new(1, 1024, 1024);
    let old = partition_dag(&root, &objects, config).unwrap();
    assert!(!old.coverage().entry_roots.contains(&shared));

    let mut changes = Objects::new();
    let new_right = node(&mut changes, [shared.clone()], 512);
    let next_root = node(&mut changes, [left, new_right], 1024);
    let next = old.repartition(&next_root, &changes).unwrap();
    assert!(next.coverage().entry_roots.contains(&shared));
    assert_eq!(
        next.cuts()
            .iter()
            .filter(|c| c.owned.contains(&shared))
            .count(),
        1
    );
    objects.remove(&right);
    objects.remove(&root);
    objects.extend(changes);
    audit(&next, &next_root, &objects, config);
}

#[test]
fn membership_rewraps_and_bare_parent_commits_reuse_all_data_shards() {
    let (root, objects) = tree(64, 4, 256);
    let data = partition_dag(&root, &objects, PartitionConfig::new(512, 2048, 4096)).unwrap();
    let index = ShardIndex::new(data, IndexLayout::Paged, HintKind::MerklePrefix);
    let (archived, c1) = assert_wrapper_reuse(index);
    assert!(!archived.query(&c1).candidates.is_empty());
}

#[test]
fn flat_handoffs_preserve_the_adr0015_content_cuts_across_wrapper_changes() {
    let (root, objects) = tree(64, 4, 4096);
    let config = PartitionConfig::new(1024, 32 * 1024, 4 * 1024 * 1024);
    let data = partition_dag(&root, &objects, config).unwrap();
    assert!(data.cuts().len() > 1);
    let index = ShardIndex::new(data, IndexLayout::Flat, HintKind::None);
    let (archived, c1) = assert_wrapper_reuse(index);
    // C1 is inside the archive's root cut, not a boundary handoff.
    assert!(archived.query(&c1).candidates.is_empty());
    let archive = archived.edition_root();
    let routes = archived.query(archive);
    assert!(archived.partition().cuts().iter().any(|cut| {
        cut.owned.contains(&c1) && routes.candidates.contains(&cut.shard.shard_id())
    }));
}

fn assert_wrapper_reuse(index: ShardIndex) -> (ShardIndex, Cid) {
    let root = index.edition_root().clone();
    let commit = |parents, seed| {
        let commit = Commit::new(
            ObjectRef::public(root.clone()),
            parents,
            None,
            "edition",
            None,
            &CommitBounds::DRAFT_DEFAULT,
        )
        .unwrap();
        let key = ObjectKey::from_array([seed; 32]);
        let encryption = if seed == 0 {
            WriteEncryption::None
        } else {
            WriteEncryption::DraftAeadV1 {
                key: &key,
                nonce: [seed; 16],
            }
        };
        encode_commit_object(
            &commit,
            CompressionCodec::NONE,
            encryption,
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            DRAFT,
        )
        .unwrap()
        .into_parts()
    };
    let (public, raw) = commit(vec![], 0);
    let public_tip = index
        .advance(&public, &Objects::from([(public.clone(), raw)]))
        .unwrap();
    assert_eq!(public_tip.edition_root(), &public);
    assert_reused(index.partition(), public_tip.partition(), &[]);

    let (c1, first_raw) = commit(vec![], 1);
    let first = index
        .advance(&c1, &Objects::from([(c1.clone(), first_raw.clone())]))
        .unwrap();
    assert_reused(index.partition(), first.partition(), &[]);
    let wrap = |slots: Vec<u8>| {
        let slots = slots
            .into_iter()
            .map(|s| AccessSlot::new(vec![s]).unwrap())
            .collect();
        let envelope = AccessEnvelope::new(c1.clone(), slots, vec![], None).unwrap();
        encode_access_envelope_object(
            &envelope,
            CompressionCodec::NONE,
            &ObjectBounds::DRAFT_DEFAULT,
            DRAFT,
        )
        .unwrap()
        .into_parts()
    };
    let (e1, raw) = wrap(vec![1]);
    let wrapped = first
        .advance(&e1, &Objects::from([(e1.clone(), raw)]))
        .unwrap();
    assert_reused(first.partition(), wrapped.partition(), &[]);
    let (rewrapped, raw) = wrap(vec![1, 2]);
    let next = wrapped
        .advance(&rewrapped, &Objects::from([(rewrapped.clone(), raw)]))
        .unwrap();
    assert_reused(
        wrapped.partition(),
        next.partition(),
        std::slice::from_ref(&e1),
    );
    assert_eq!(next.added().len(), 1);
    assert_eq!(next.removed(), wrapped.added());
    assert_eq!(
        next.query(&rewrapped).candidates,
        next.added().iter().collect::<Vec<_>>()
    );
    assert_eq!(wrapped.edition_root(), &e1);

    let (c2, raw) = commit(vec![CommitParentRef::bare(c1.clone())], 2);
    let tip = next
        .advance(&c2, &Objects::from([(c2.clone(), raw)]))
        .unwrap();
    assert_eq!(tip.added().len(), 1);
    assert_eq!(tip.removed().len(), 2);
    assert_eq!(tip.query(&root).candidates, index.query(&root).candidates);
    let second = tip.partition();
    assert_reused(next.partition(), second, &[rewrapped, c1.clone()]);
    assert!(!second.cuts().iter().any(|cut| cut.owned.contains(&c1)));
    assert_eq!(second.cuts().len(), index.partition().cuts().len() + 1);
    assert_eq!(
        second.cuts()[second.coverage().root_shard_indices[0]]
            .implicit
            .stop_boundaries(),
        &[root]
    );

    // A separate opt-in archival root, never an implicit link to history.
    let bounds = CommitBounds::DRAFT_DEFAULT;
    let history = HistoryIndex::rolling_window(vec![c2, c1.clone()], &bounds).unwrap();
    let (archive, raw) = encode_history_index_object(
        &history,
        CompressionCodec::NONE,
        &ObjectBounds::DRAFT_DEFAULT,
        &bounds,
        DRAFT,
    )
    .unwrap()
    .into_parts();
    let archived = tip
        .advance(
            &archive,
            &Objects::from([(archive.clone(), raw), (c1.clone(), first_raw)]),
        )
        .unwrap();
    assert_eq!(archived.edition_root(), &archive);
    assert!(tip.query(&c1).candidates.is_empty());
    assert!(tip.query(&archive).candidates.is_empty());
    (archived, c1)
}

#[test]
fn external_index_edits_reuse_untouched_pages_and_hints_never_change_ownership() {
    let (root, objects) = tree(64, 4, 256);
    let data = partition_dag(&root, &objects, PartitionConfig::new(512, 1024, 2048)).unwrap();
    let (left, right) = {
        let children =
            decode_envelope(&objects[&root], &ObjectBounds::DRAFT_DEFAULT, DRAFT).unwrap();
        (children.links()[0].clone(), children.links()[1].clone())
    };
    let mut changes = Objects::new();
    let new_root = node(&mut changes, [left, right], 256);
    for layout in [IndexLayout::Flat, IndexLayout::Paged] {
        let baseline = ShardIndex::new(data.clone(), layout, HintKind::None);
        for hints in [HintKind::None, HintKind::Bloom, HintKind::MerklePrefix] {
            let old = ShardIndex::new(data.clone(), layout, hints);
            assert!(old.index_blocks().eq(baseline.index_blocks()));
            let new = old.advance(&new_root, &changes).unwrap();
            assert!(!new.added().is_empty() && !new.removed().is_empty());
            let rebuilt = ShardIndex::new(new.partition().clone(), layout, hints);
            assert!(new.index_blocks().eq(rebuilt.index_blocks()));
            assert!(new.hint_blocks().eq(rebuilt.hint_blocks()));
            if layout == IndexLayout::Paged {
                assert!(new.index_blocks().skip(1).any(|page| {
                    old.index_blocks()
                        .any(|p| Arc::ptr_eq(p.bytes(), page.bytes()))
                }));
            }
            for cut in data.cuts() {
                for cid in &cut.owned {
                    let route = old.query(cid);
                    let is_entry = cut.implicit.entry_roots().contains(cid);
                    assert_eq!(
                        route.candidates.contains(&cut.shard.shard_id()),
                        is_entry || hints != HintKind::None
                    );
                    for block in route.index_blocks.iter().chain(&route.hint_blocks) {
                        block.cid().verify_raw_bytes(block.bytes()).unwrap();
                    }
                    if !is_entry && hints == HintKind::MerklePrefix {
                        let [parent, child] = route.hint_blocks.as_slice() else {
                            panic!("missing prefix proof")
                        };
                        let key = child.cid().as_canonical_bytes();
                        assert!(parent.bytes().windows(key.len()).any(|w| w == key));
                    }
                }
            }
        }
    }
}

#[test]
fn experimental_inventory_cannot_be_reused_by_ordinary_graph_or_coverage_checks() {
    let (root, objects) = tree(4, 4, 128);
    let config = PartitionConfig {
        layout: SMALL,
        ..PartitionConfig::new(1, 2048, 2048)
    };
    let result = partition_dag(&root, &objects, config).unwrap();
    let shard = &result.cuts()[0].shard;
    let descriptor = shard.descriptor();
    let pages = shard.manifest().pages();
    let inventory = verify_shard_inventory_with_layout(
        descriptor,
        pages,
        &objects,
        &config.shard_bounds,
        DRAFT,
        SMALL,
    )
    .unwrap();
    let envelopes: BTreeMap<_, _> = objects
        .iter()
        .map(|(cid, raw)| {
            (
                cid.clone(),
                decode_envelope(raw, &config.object_bounds, DRAFT).unwrap(),
            )
        })
        .collect();
    assert!(
        verify_shard_link_graph_with_layout(
            descriptor,
            &inventory,
            &envelopes,
            &config.shard_bounds,
            &config.object_bounds,
            DRAFT,
            SMALL,
        )
        .unwrap()
        .is_structurally_complete()
    );
    assert!(
        verify_shard_link_graph(descriptor, &inventory, &envelopes)
            .unwrap_err()
            .is_local_fault()
    );
    assert!(verify_shard_structural(descriptor, pages, &objects).is_err());
    let bounds = ShardBounds {
        max_manifest_pages: 1,
        ..config.shard_bounds
    };
    assert!(matches!(
        verify_edition_coverage_with_layout(&root, [descriptor], &bounds, DRAFT, SMALL),
        Err(EditionCoverageError::InvalidDescriptor {
            error: ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestPageCount,
                ..
            },
            ..
        })
    ));
}

#[test]
fn invalid_limits_missing_objects_and_unverified_or_unknown_links_do_not_produce_cuts() {
    let mut objects = Objects::new();
    let missing = Cid::from_draft_sha256(b"missing");
    let root = node(&mut objects, [missing.clone()], 128);
    let config = PartitionConfig::new(1, 128, 128);
    assert!(matches!(
        partition_dag(&root, &objects, PartitionConfig::new(10, 9, 11)),
        Err(PartitionError::InvalidConfig(_))
    ));
    assert!(matches!(
        partition_dag(&root, &objects, PartitionConfig::new(1, 32, 64)),
        Err(PartitionError::OversizeObject { .. })
    ));
    assert!(matches!(partition_dag(&root, &objects, config),
        Err(PartitionError::Lookup { cid, error: LocalStoreError::UnavailableLocally }) if cid == missing));
    objects.insert(missing, vec![0xff]);
    assert!(matches!(
        partition_dag(&root, &objects, config),
        Err(PartitionError::Object(CompletenessError {
            error: ObjectError::CidMismatch { .. },
            ..
        }))
    ));
    let unknown = put(&mut objects, vec![0xff]);
    assert!(matches!(
        partition_dag(&unknown, &objects, config),
        Err(PartitionError::Object(CompletenessError {
            error: ObjectError::UnknownEnvelopeVersion { .. },
            ..
        }))
    ));
}
