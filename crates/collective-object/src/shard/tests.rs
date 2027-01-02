//! Unit tests for `collective-object::shard` covering canonical determinism,
//! single-leaf fast path, multi-page balanced trees, pre-descent bound checks,
//! domain separation, and peer-vs-publisher-vs-policy fault classification.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::RefCell;

use crate::cid::{Cid, CidVersion, HashAlgorithm};
use crate::envelope::EnvelopeVersion;
use crate::error::{LinkOrderViolation, ObjectBounds, ObjectError};
use crate::id::FormatPolicy;
use crate::shard::{
    DRAFT_V1_INTERNAL_FANOUT, DRAFT_V1_LEAF_CAPACITY, FnManifestPageLookup, ManifestChildRef,
    ManifestEntry, ManifestInternalPage, ManifestLeafPage, ManifestPage, ManifestVerification,
    SHARD_DOMAIN_MAGIC, ShardBoundKind, ShardBounds, ShardCidListField, ShardDescriptor,
    ShardDescriptorVersion, ShardError, ShardFaultAttribution, ShardFormat, ShardId, ShardLayout,
    ShardLayoutViolation, ShardOverflowField, ShardRecordKind, ShardSplitRule,
    UnsupportedVersionReason, build_manifest, build_shard, build_shard_with_layout,
    decode_manifest_page, decode_shard_descriptor, encode_manifest_page, encode_shard_descriptor,
    verify_and_decode_manifest_page, verify_and_decode_manifest_page_with_layout,
    verify_and_decode_shard_descriptor, verify_and_decode_shard_descriptor_with_layout,
    verify_manifest, verify_manifest_entry_bytes, verify_manifest_with_layout,
};
use crate::wire::{decode_envelope, encode_uvarint};

fn sample_cid(label: &str) -> Cid {
    Cid::from_draft_sha256(label.as_bytes())
}

fn make_entries(count: usize) -> Vec<ManifestEntry> {
    (0..count)
        .map(|i| {
            let cid = sample_cid(&format!("obj-{i:05}"));
            let len = 100 + ((i as u64 * 37) % 4096);
            ManifestEntry::new(cid, len).expect("non-zero entry length")
        })
        .collect()
}

fn permute_reverse<T: Clone>(items: &[T]) -> Vec<T> {
    let mut out = items.to_vec();
    out.reverse();
    out
}

fn permute_stride<T: Clone>(items: &[T], step: usize) -> Vec<T> {
    if items.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(items.len());
    let mut visited = vec![false; items.len()];
    let mut idx = 0;
    for _ in 0..items.len() {
        while visited[idx] {
            idx = (idx + 1) % items.len();
        }
        visited[idx] = true;
        out.push(items[idx].clone());
        idx = (idx + step) % items.len();
    }
    out
}

#[test]
fn permutation_invariance_single_page_and_multi_page_single_and_multi_root() {
    for &(count, root_count, stop_count, expected_depth) in &[
        (1, 1, 0, 0u8),
        (5, 1, 1, 0u8),
        (DRAFT_V1_LEAF_CAPACITY, 3, 2, 0u8),
        (DRAFT_V1_LEAF_CAPACITY + 1, 1, 1, 1u8),
        (DRAFT_V1_LEAF_CAPACITY + 1, 4, 3, 1u8),
        (
            DRAFT_V1_LEAF_CAPACITY * DRAFT_V1_INTERNAL_FANOUT + 1,
            3,
            2,
            2u8,
        ),
    ] {
        let entries = make_entries(count);
        let roots: Vec<Cid> = entries
            .iter()
            .take(root_count)
            .map(|e| e.object_cid().clone())
            .collect();
        let stops: Vec<Cid> = (0..stop_count)
            .map(|i| sample_cid(&format!("stop-{count}-{i}")))
            .collect();

        let built_fwd = build_shard(
            ShardFormat::DRAFT_V1,
            entries.clone(),
            roots.clone(),
            stops.clone(),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("forward build");

        let built_rev = build_shard(
            ShardFormat::DRAFT_V1,
            permute_reverse(&entries),
            permute_reverse(&roots),
            permute_reverse(&stops),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("reverse build");

        // Also feed duplicate exact entries (DAG diamond) under stride permutation.
        let mut with_dups = permute_stride(&entries, 7);
        with_dups.push(entries[0].clone());
        let mut dup_roots = permute_stride(&roots, 3);
        dup_roots.push(roots[0].clone());

        let built_strided = build_shard(
            ShardFormat::DRAFT_V1,
            with_dups,
            dup_roots,
            permute_stride(&stops, 5),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("strided build");

        assert_eq!(built_fwd.manifest().depth(), expected_depth);
        assert_eq!(built_fwd.shard_id(), built_rev.shard_id());
        assert_eq!(built_fwd.shard_id(), built_strided.shard_id());
        assert_eq!(built_fwd.descriptor_bytes(), built_rev.descriptor_bytes());
        assert_eq!(
            built_fwd.descriptor_bytes(),
            built_strided.descriptor_bytes()
        );
        assert_eq!(
            built_fwd.manifest().manifest_root(),
            built_rev.manifest().manifest_root()
        );
        assert_eq!(built_fwd.manifest().pages(), built_rev.manifest().pages());
        assert_eq!(
            built_fwd.manifest().ordered_pages(),
            built_strided.manifest().ordered_pages()
        );

        // Full verification round-trip.
        let decoded_desc = verify_and_decode_shard_descriptor(
            built_fwd.shard_id(),
            built_fwd.descriptor_bytes(),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("verify descriptor");
        assert_eq!(&decoded_desc, built_fwd.descriptor());

        let verified = verify_manifest(
            &decoded_desc,
            built_fwd.manifest().pages(),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("verify manifest");
        let ManifestVerification::Complete(v) = verified else {
            panic!("expected complete manifest verification");
        };
        assert_eq!(v.total_objects(), count as u64);
        assert_eq!(v.total_bytes(), built_fwd.descriptor().total_bytes());
        assert_eq!(v.depth(), expected_depth);
        assert_eq!(v.page_count(), built_fwd.manifest().pages().len());
        assert_eq!(
            v.manifest_metadata_bytes(),
            built_fwd.manifest().manifest_metadata_bytes()
        );
    }
}

#[test]
fn domain_separation_from_edition_object_envelopes() {
    let entries = make_entries(3);
    let root = entries[0].object_cid().clone();
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        [root],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build shard");

    // Edition ObjectEnvelope decoder must reject ShardDescriptor & ManifestPage
    // bytes with UnknownEnvelopeVersion(0x00).
    assert_eq!(
        decode_envelope(
            built.descriptor_bytes(),
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x00),
        })
    );
    let leaf_bytes = &built.manifest().ordered_pages()[0].raw_bytes();
    assert_eq!(
        decode_envelope(
            leaf_bytes,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x00),
        })
    );

    // Conversely, shard decoders must reject edition ObjectEnvelope bytes.
    let obj_bytes = b"\x81\x00\x81\x81\x00\x001890";
    let err = decode_shard_descriptor(
        obj_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(err.fault_attribution(), ShardFaultAttribution::Publisher);
    assert!(matches!(err, ShardError::MalformedEncoding { .. }));

    // And a ManifestLeafPage supplied as a ShardDescriptor fails cleanly.
    let kind_err = decode_shard_descriptor(
        leaf_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        kind_err,
        ShardError::UnexpectedRecordKind {
            expected: "ShardDescriptor",
            actual: ShardRecordKind::ManifestLeafPage,
        }
    );
    assert_eq!(
        kind_err.fault_attribution(),
        ShardFaultAttribution::Publisher
    );
}

#[test]
fn rejects_wrapped_single_leaf_without_descending_into_children() {
    let entries = make_entries(3);
    let mut sorted = entries.clone();
    sorted.sort();
    let leaf = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        sorted.clone(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("leaf");
    let leaf_bytes = encode_manifest_page(
        &ManifestPage::Leaf(leaf.clone()),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode leaf");
    let leaf_cid = Cid::from_draft_sha256(&leaf_bytes);

    // Hand-craft a raw 1-child internal wrapper over the 3-entry leaf.
    let mut wrapped_root = Vec::new();
    wrapped_root.extend_from_slice(SHARD_DOMAIN_MAGIC);
    wrapped_root.push(ShardDescriptorVersion::DRAFT_V1.as_u8());
    wrapped_root.push(ShardRecordKind::ManifestInternalPage.as_draft_u8());
    wrapped_root.push(1u8); // tree_level = 1
    encode_uvarint(1, &mut wrapped_root); // 1 child!
    wrapped_root.extend_from_slice(leaf_cid.as_canonical_bytes());
    wrapped_root.extend_from_slice(leaf.min_object_cid().as_canonical_bytes());
    wrapped_root.extend_from_slice(leaf.max_object_cid().as_canonical_bytes());
    encode_uvarint(leaf.object_count(), &mut wrapped_root);
    encode_uvarint(leaf.total_bytes(), &mut wrapped_root);

    let wrapped_root_cid = Cid::from_draft_sha256(&wrapped_root);

    // Standalone decode rejects 1-child internal page as UnaryInternalPage.
    let standalone_err = decode_manifest_page(
        &wrapped_root,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        standalone_err,
        ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::UnaryInternalPage,
        }
    );
    assert_eq!(
        standalone_err.fault_attribution(),
        ShardFaultAttribution::Publisher
    );

    // verify_manifest rejects as WrappedSingleLeaf with 0 child lookups.
    let descriptor = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        wrapped_root_cid.clone(),
        vec![sorted[0].object_cid().clone()],
        vec![],
        3,
        leaf.total_bytes(),
    )
    .expect("descriptor");

    let child_lookups = RefCell::new(0usize);
    let lookup = FnManifestPageLookup(|cid: &Cid| {
        if cid == &wrapped_root_cid {
            Some(wrapped_root.clone())
        } else {
            *child_lookups.borrow_mut() += 1;
            Some(leaf_bytes.clone())
        }
    });

    let err = verify_manifest(
        &descriptor,
        &lookup,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::WrappedSingleLeaf,
        }
    );
    assert_eq!(err.fault_attribution(), ShardFaultAttribution::Publisher);
    assert_eq!(*child_lookups.borrow(), 0);
}

#[test]
fn rejects_excessive_depth_pages_and_metadata_bounds_before_child_traversal() {
    let entries = make_entries(DRAFT_V1_LEAF_CAPACITY + 1); // 33 objects -> depth 1, 3 pages
    let root_obj = entries[0].object_cid().clone();
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        [root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build depth-1 shard");
    let root_cid = built.descriptor().manifest_root().clone();

    // 1. Excessive depth rejected before ANY lookup.
    let lookups = RefCell::new(0usize);
    let counting = FnManifestPageLookup(|cid: &Cid| {
        *lookups.borrow_mut() += 1;
        built.manifest().pages().get(cid).cloned()
    });
    let depth_bounds = ShardBounds {
        max_manifest_depth: 0,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let err = verify_manifest(
        built.descriptor(),
        &counting,
        &depth_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestDepth,
            actual: 1,
            limit: 0,
        }
    );
    assert_eq!(err.fault_attribution(), ShardFaultAttribution::Publisher);
    assert_eq!(*lookups.borrow(), 0);

    // 2. Excessive page count rejected before ANY lookup.
    let page_bounds = ShardBounds {
        max_manifest_pages: 2,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let err = verify_manifest(
        built.descriptor(),
        &counting,
        &page_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageCount,
            actual: 3,
            limit: 2,
        }
    );
    assert_eq!(err.fault_attribution(), ShardFaultAttribution::Publisher);
    assert_eq!(*lookups.borrow(), 0);

    // 3. Excessive metadata bytes rejected after verifying root, BEFORE fetching any child!
    let child_lookups = RefCell::new(0usize);
    let root_only_tracker = FnManifestPageLookup(|cid: &Cid| {
        if cid != &root_cid {
            *child_lookups.borrow_mut() += 1;
        }
        built.manifest().pages().get(cid).cloned()
    });
    let meta_bounds = ShardBounds {
        max_manifest_metadata_bytes: 300,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let err = verify_manifest(
        built.descriptor(),
        &root_only_tracker,
        &meta_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestMetadataBytes,
            limit: 300,
            ..
        }
    ));
    assert_eq!(err.fault_attribution(), ShardFaultAttribution::Publisher);
    assert_eq!(*child_lookups.borrow(), 0);
}

#[test]
fn fault_attribution_peer_vs_publisher_vs_policy_gap() {
    let entries = make_entries(4);
    let root_obj = entries[0].object_cid().clone();
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        [root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build");

    // Peer fault: 1-bit flip in descriptor bytes.
    let mut flipped = built.descriptor_bytes().to_vec();
    let last = flipped.len() - 1;
    flipped[last] ^= 0x01;
    let err = verify_and_decode_shard_descriptor(
        built.shard_id(),
        &flipped,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(err, ShardError::IntegrityMismatch { .. }));
    assert!(err.is_peer_fault());

    // Peer fault: 1-bit flip in manifest page bytes.
    let mut bad_pages: BTreeMap<Cid, Vec<u8>> = built.manifest().pages().clone();
    let root_cid = built.descriptor().manifest_root().clone();
    bad_pages.get_mut(&root_cid).expect("root")[11] ^= 0x01;
    let err = verify_manifest(
        built.descriptor(),
        &bad_pages,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(err, ShardError::IntegrityMismatch { .. }));
    assert!(err.is_peer_fault());

    // PolicyGap: DurableOnly rejects draft ShardId & draft descriptor_version.
    let err = verify_and_decode_shard_descriptor(
        built.shard_id(),
        built.descriptor_bytes(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        }
    );
    assert!(err.is_policy_gap());

    let err = decode_shard_descriptor(
        built.descriptor_bytes(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::UnsupportedDescriptorVersion {
            version: ShardDescriptorVersion::DRAFT_V1,
            reason: UnsupportedVersionReason::DraftNotAllowed,
        }
    );
    assert!(err.is_policy_gap());

    // Verify entry bytes: CID mismatch -> Peer, length mismatch on CID-valid bytes -> Publisher!
    let raw_obj = b"exact-object-bytes";
    let obj_cid = Cid::from_draft_sha256(raw_obj);
    let good_entry = ManifestEntry::new(obj_cid.clone(), raw_obj.len() as u64).unwrap();
    assert_eq!(
        verify_manifest_entry_bytes(
            &good_entry,
            raw_obj,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        ),
        Ok(())
    );

    let peer_err = verify_manifest_entry_bytes(
        &good_entry,
        b"wrong-object-bytes",
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(peer_err, ShardError::IntegrityMismatch { .. }));
    assert!(peer_err.is_peer_fault());

    let dishonest_entry = ManifestEntry::new(obj_cid.clone(), 5).unwrap();
    let pub_err = verify_manifest_entry_bytes(
        &dishonest_entry,
        raw_obj,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        pub_err,
        ShardError::EntryByteLengthMismatch {
            object_cid: obj_cid,
            expected: 5,
            actual: raw_obj.len() as u64,
        }
    );
    assert!(pub_err.is_publisher_fault());

    // PolicyGap on foreign non-entry object CID.
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x82),
        &[0xab; 48],
    )
    .unwrap();
    let foreign_entry = ManifestEntry::new(foreign_cid, 12).unwrap();
    let gap_err = verify_manifest_entry_bytes(
        &foreign_entry,
        b"twelve-bytes",
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        gap_err,
        ShardError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::from_u8(0x82),
        }
    );
    assert!(gap_err.is_policy_gap());
}

#[test]
fn detects_checked_arithmetic_overflow_in_internal_pages() {
    let mut cids = [
        sample_cid("k-0"),
        sample_cid("k-1"),
        sample_cid("k-2"),
        sample_cid("k-3"),
    ];
    cids.sort();
    let p0 = sample_cid("page-0");
    let p1 = sample_cid("page-1");

    // 1. subtree_object_count overflow
    let c0 = ManifestChildRef::new(
        p0.clone(),
        cids[0].clone(),
        cids[1].clone(),
        u64::MAX - 5,
        u64::MAX - 5,
        ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
    )
    .expect("valid child 0");
    let c1 = ManifestChildRef::new(
        p1.clone(),
        cids[2].clone(),
        cids[3].clone(),
        10,
        10,
        ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
    )
    .expect("valid child 1");
    let err = ManifestInternalPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        1,
        vec![c0, c1],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::ArithmeticOverflow {
            field: ShardOverflowField::SubtreeObjectCount,
        }
    );
    assert!(err.is_publisher_fault());

    // 2. subtree_total_bytes overflow (while subtree_object_count fits in u64)
    let b0 = ManifestChildRef::new(
        p0,
        cids[0].clone(),
        cids[1].clone(),
        5_000_000_000_000,
        10_000_000_000_000_000_000,
        ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
    )
    .expect("valid child b0");
    let b1 = ManifestChildRef::new(
        p1,
        cids[2].clone(),
        cids[3].clone(),
        5_000_000_000_000,
        10_000_000_000_000_000_000,
        ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
    )
    .expect("valid child b1");
    let err = ManifestInternalPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        1,
        vec![b0, b1],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::ArithmeticOverflow {
            field: ShardOverflowField::SubtreeTotalBytes,
        }
    );
    assert!(err.is_publisher_fault());
}

#[test]
fn verifies_incomplete_manifest_frontier_reporting() {
    let entries = make_entries(DRAFT_V1_LEAF_CAPACITY + 1);
    let root_obj = entries[0].object_cid().clone();
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        [root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build");

    // Empty lookup reports missing manifest_root.
    let empty: BTreeMap<Cid, Vec<u8>> = BTreeMap::new();
    let res = verify_manifest(
        built.descriptor(),
        &empty,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("incomplete");
    assert_eq!(
        res,
        ManifestVerification::Incomplete {
            missing_pages: vec![built.descriptor().manifest_root().clone()],
        }
    );

    // Root-only lookup verifies root and reports both missing leaves.
    let mut root_only = BTreeMap::new();
    let root_cid = built.descriptor().manifest_root().clone();
    root_only.insert(
        root_cid.clone(),
        built.manifest().pages().get(&root_cid).unwrap().clone(),
    );
    let res = verify_manifest(
        built.descriptor(),
        &root_only,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("incomplete leaves");
    assert_eq!(res.missing_pages().len(), 2);
}

#[test]
fn explicit_layout_round_trips_only_under_the_selected_tree_rules() {
    let bounds = &ShardBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    for (split_rule, first_leaf, first_fanout) in [
        (ShardSplitRule::Balanced, 2, 5),
        (ShardSplitRule::GreedyLeftPacked, 3, 7),
    ] {
        let layout = ShardLayout {
            leaf_capacity: 4,
            single_leaf_max_entries: 3,
            split_rule,
            ..ShardLayout::DRAFT_V1
        };
        for (n, depth) in [(3, 0), (4, 1), (33, 2)] {
            let entries = make_entries(n);
            let built = build_shard_with_layout(
                ShardFormat::DRAFT_V1,
                entries.iter().rev().cloned(),
                [entries[0].object_cid().clone()],
                [],
                bounds,
                policy,
                layout,
            )
            .unwrap();
            let descriptor = verify_and_decode_shard_descriptor_with_layout(
                built.shard_id(),
                built.descriptor_bytes(),
                bounds,
                policy,
                layout,
            )
            .unwrap();
            let pages = built.manifest().pages();
            let verified =
                verify_manifest_with_layout(&descriptor, pages, bounds, policy, layout).unwrap();
            assert_eq!(verified.as_complete().unwrap().depth(), depth);
            if n == 4 {
                assert_eq!(
                    built.manifest().ordered_pages()[0].page().total_objects(),
                    first_leaf
                );
                assert!(matches!(
                    verify_manifest(&descriptor, pages, bounds, policy),
                    Err(ShardError::NonCanonicalLayout {
                        violation: ShardLayoutViolation::WrappedSingleLeaf
                    })
                ));
            }
            if n == 33 {
                let fanouts: Vec<_> = built
                    .manifest()
                    .ordered_pages()
                    .iter()
                    .filter_map(|p| match p.page() {
                        ManifestPage::Internal(i) => Some(i.children().len()),
                        ManifestPage::Leaf(_) => None,
                    })
                    .collect();
                assert_eq!(fanouts, [first_fanout, 9 - first_fanout, 2]);
                let other = ShardLayout {
                    split_rule: match split_rule {
                        ShardSplitRule::Balanced => ShardSplitRule::GreedyLeftPacked,
                        ShardSplitRule::GreedyLeftPacked => ShardSplitRule::Balanced,
                    },
                    ..layout
                };
                assert!(
                    verify_manifest_with_layout(&descriptor, pages, bounds, policy, other).is_err()
                );
                let shallow = ShardBounds {
                    max_manifest_depth: 1,
                    ..*bounds
                };
                let no_lookup =
                    FnManifestPageLookup(|_: &Cid| panic!("must reject before page intake"));
                assert!(matches!(
                    verify_manifest_with_layout(&descriptor, &no_lookup, &shallow, policy, layout),
                    Err(ShardError::BoundsExceeded {
                        kind: ShardBoundKind::ManifestDepth,
                        ..
                    })
                ));
            }
        }
    }
}

#[test]
fn larger_simulator_pages_do_not_relax_wire_caps_or_miscount_varints() {
    let layout = ShardLayout {
        leaf_capacity: 128,
        internal_fanout: 128,
        single_leaf_max_entries: 128,
        split_rule: ShardSplitRule::GreedyLeftPacked,
    };
    let bounds = ShardBounds {
        max_manifest_depth: 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let policy = FormatPolicy::AllowDraft;
    let entries = make_entries(1025);
    let root = entries[0].object_cid().clone();
    let built = build_shard_with_layout(
        ShardFormat::DRAFT_V1,
        entries,
        [root],
        [],
        &bounds,
        policy,
        layout,
    )
    .unwrap();
    let pages = built.manifest();
    assert!(
        verify_manifest_with_layout(built.descriptor(), pages.pages(), &bounds, policy, layout)
            .unwrap()
            .as_complete()
            .is_some()
    );
    for page in [
        &pages.ordered_pages()[0],
        pages.ordered_pages().last().unwrap(),
    ] {
        assert_eq!(
            &verify_and_decode_manifest_page_with_layout(
                page.cid(),
                page.raw_bytes(),
                &bounds,
                policy,
                layout,
            )
            .unwrap(),
            page.page()
        );
        assert!(
            verify_and_decode_manifest_page(page.cid(), page.raw_bytes(), &bounds, policy).is_err()
        );
        assert!(encode_manifest_page(page.page(), &bounds, policy).is_err());
    }
    assert!(encode_shard_descriptor(built.descriptor(), &bounds, policy).is_err());
    assert!(
        verify_and_decode_shard_descriptor(
            built.shard_id(),
            built.descriptor_bytes(),
            &bounds,
            policy
        )
        .is_err()
    );
    assert!(
        verify_manifest_with_layout(
            built.descriptor(),
            pages.pages(),
            &bounds,
            FormatPolicy::DurableOnly,
            layout
        )
        .unwrap_err()
        .is_policy_gap()
    );

    for n in [1025, 128 * 129, 128 * 256 + 1] {
        let plan = layout.plan_for(n).unwrap();
        let mut sum = 0;
        for level in 0..=plan.depth() {
            for i in 0..plan.level_count(level) {
                sum += plan.min_page_bytes(level, i);
            }
        }
        assert_eq!(plan.min_total_metadata_bytes(), sum);
    }
    for invalid in [
        ShardLayout {
            single_leaf_max_entries: 0,
            ..layout
        },
        ShardLayout {
            single_leaf_max_entries: 129,
            ..layout
        },
        ShardLayout {
            internal_fanout: 2,
            ..layout
        },
        ShardLayout {
            leaf_capacity: 0,
            ..layout
        },
    ] {
        assert!(invalid.plan_for(10).is_err());
    }
}

#[test]
fn canonical_layout_plan_exact_boundaries() {
    let layout = ShardLayout::DRAFT_V1;
    let p1 = layout.plan_for(1).unwrap();
    assert_eq!(p1.depth(), 0);
    assert_eq!(p1.total_pages(), 1);

    let p32 = layout.plan_for(32).unwrap();
    assert_eq!(p32.depth(), 0);
    assert_eq!(p32.total_pages(), 1);

    let p33 = layout.plan_for(33).unwrap();
    assert_eq!(p33.depth(), 1);
    assert_eq!(p33.total_pages(), 3);
    assert_eq!(p33.subtree_object_count(0, 0), 17);
    assert_eq!(p33.subtree_object_count(0, 1), 16);

    let p256 = layout.plan_for(256).unwrap();
    assert_eq!(p256.depth(), 1);
    assert_eq!(p256.total_pages(), 9);

    let p257 = layout.plan_for(257).unwrap();
    assert_eq!(p257.depth(), 2);
    assert_eq!(p257.total_pages(), 12);
    assert_eq!(p257.subtree_object_count(1, 0), 145);
    assert_eq!(p257.subtree_object_count(1, 1), 112);

    let pmax = layout.plan_for(131_072).unwrap();
    assert_eq!(pmax.depth(), 4);
    assert_eq!(pmax.total_pages(), 4_681);

    // Ensure non-canonical sorting & duplicate detection work directly.
    let a = sample_cid("a");
    let b = sample_cid("b");
    let (lo, hi) = if a < b { (a, b) } else { (b, a) };
    let err = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        vec![
            ManifestEntry::new(hi.clone(), 10).unwrap(),
            ManifestEntry::new(lo.clone(), 10).unwrap(),
        ],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::UnsortedOrDuplicateCids {
            field: ShardCidListField::ManifestEntries,
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        }
    );

    let dup_err = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        vec![
            ManifestEntry::new(lo.clone(), 10).unwrap(),
            ManifestEntry::new(lo.clone(), 10).unwrap(),
        ],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        dup_err,
        ShardError::UnsortedOrDuplicateCids {
            field: ShardCidListField::ManifestEntries,
            index: 1,
            kind: LinkOrderViolation::Duplicate,
        }
    );

    // Verify encode/decode round-trip of manifest page & ShardId text parsing.
    let leaf = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        vec![ManifestEntry::new(lo, 42).unwrap()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let page = ManifestPage::Leaf(leaf);
    let raw =
        encode_manifest_page(&page, &ShardBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft).unwrap();
    let cid = Cid::from_draft_sha256(&raw);
    let decoded = verify_and_decode_manifest_page(
        &cid,
        &raw,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(decoded, page);

    let sid = ShardId::from_draft_sha256(b"desc");
    assert_eq!(ShardId::from_text(&sid.to_text()), Ok(sid.clone()));
    assert_eq!(
        ShardId::from_canonical_bytes(sid.as_canonical_bytes()),
        Ok(sid)
    );

    // Verify encode_shard_descriptor rejects DurableOnly.
    let desc = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        cid,
        vec![hi],
        vec![],
        1,
        42,
    )
    .unwrap();
    assert_eq!(
        encode_shard_descriptor(
            &desc,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly
        ),
        Err(ShardError::UnsupportedDescriptorVersion {
            version: ShardDescriptorVersion::DRAFT_V1,
            reason: UnsupportedVersionReason::DraftNotAllowed,
        })
    );
}

#[test]
fn build_manifest_rejects_conflicting_duplicate_lengths() {
    let cid = sample_cid("dup-conflict");
    let err = build_manifest(
        ShardFormat::DRAFT_V1,
        [
            ManifestEntry::new(cid.clone(), 100).unwrap(),
            ManifestEntry::new(cid.clone(), 200).unwrap(),
        ],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::EntryByteLengthMismatch {
            object_cid: cid,
            expected: 100,
            actual: 200,
        }
    );
    assert!(err.is_publisher_fault());
}

#[test]
fn handles_u64_max_totals_and_remaining_layout_edge_cases() {
    // 1. Extreme u64::MAX totals reject cleanly at descriptor validation without panic/overflow.
    let err = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        sample_cid("huge-root"),
        vec![sample_cid("huge-entry")],
        vec![],
        u64::MAX,
        u64::MAX,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestDepth,
            limit: 4,
            ..
        }
    ));
    assert!(err.is_publisher_fault());

    // 2. ExpectedInternalRoot when total_objects > leaf_capacity yet manifest_root is a leaf.
    let leaf = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        vec![ManifestEntry::new(sample_cid("e0"), 100).unwrap()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let leaf_raw = encode_manifest_page(
        &ManifestPage::Leaf(leaf),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let leaf_cid = Cid::from_draft_sha256(&leaf_raw);
    let desc = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        leaf_cid.clone(),
        vec![sample_cid("e0")],
        vec![],
        33,
        3300,
    )
    .unwrap();
    let mut pages = BTreeMap::new();
    pages.insert(leaf_cid, leaf_raw);
    let err = verify_manifest(
        &desc,
        &pages,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::ExpectedInternalRoot { expected_depth: 1 },
        }
    );

    // 3. InvalidKeyRange reports exact child_index == 1 during wire decode.
    let mut keys = [
        sample_cid("kr-0"),
        sample_cid("kr-1"),
        sample_cid("kr-2"),
        sample_cid("kr-3"),
    ];
    keys.sort();
    let mut bad_range = Vec::new();
    bad_range.extend_from_slice(SHARD_DOMAIN_MAGIC);
    bad_range.push(ShardDescriptorVersion::DRAFT_V1.as_u8());
    bad_range.push(ShardRecordKind::ManifestInternalPage.as_draft_u8());
    bad_range.push(1u8);
    encode_uvarint(2, &mut bad_range);
    // Child 0 valid (count 2, min < max)
    bad_range.extend_from_slice(sample_cid("p0").as_canonical_bytes());
    bad_range.extend_from_slice(keys[0].as_canonical_bytes());
    bad_range.extend_from_slice(keys[1].as_canonical_bytes());
    encode_uvarint(2, &mut bad_range);
    encode_uvarint(200, &mut bad_range);
    // Child 1 invalid (count 2, min == max!)
    bad_range.extend_from_slice(sample_cid("p1").as_canonical_bytes());
    bad_range.extend_from_slice(keys[2].as_canonical_bytes());
    bad_range.extend_from_slice(keys[2].as_canonical_bytes());
    encode_uvarint(2, &mut bad_range);
    encode_uvarint(200, &mut bad_range);

    let err = decode_manifest_page(
        &bad_range,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(err, ShardError::InvalidKeyRange { child_index: 1 });
    assert!(err.is_publisher_fault());

    // 4. ChildKeyRangeMismatch when child leaf's actual min/max differs from parent ref.
    let entries = make_entries(33);
    let mut sorted = entries.clone();
    sorted.sort();
    let l0_entries = sorted[0..17].to_vec();
    let l1_entries = sorted[17..33].to_vec();
    let l0 = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        l0_entries.clone(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let l1 = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        l1_entries.clone(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let l0_raw = encode_manifest_page(
        &ManifestPage::Leaf(l0.clone()),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let l1_raw = encode_manifest_page(
        &ManifestPage::Leaf(l1.clone()),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let l0_cid = Cid::from_draft_sha256(&l0_raw);
    let l1_cid = Cid::from_draft_sha256(&l1_raw);

    // Parent commits a strictly smaller fake min for l0 while matching counts/bytes!
    let fake_min = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &[0x00; 32],
    )
    .unwrap();
    let bad_parent = ManifestInternalPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        1,
        vec![
            ManifestChildRef::new(
                l0_cid.clone(),
                fake_min,
                l0.max_object_cid().clone(),
                l0.object_count(),
                l0.total_bytes(),
                ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
            )
            .unwrap(),
            ManifestChildRef::new(
                l1_cid.clone(),
                l1.min_object_cid().clone(),
                l1.max_object_cid().clone(),
                l1.object_count(),
                l1.total_bytes(),
                ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
            )
            .unwrap(),
        ],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let parent_raw = encode_manifest_page(
        &ManifestPage::Internal(bad_parent),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let parent_cid = Cid::from_draft_sha256(&parent_raw);
    let parent_desc = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        parent_cid.clone(),
        vec![l0_entries[0].object_cid().clone()],
        vec![],
        33,
        l0.total_bytes() + l1.total_bytes(),
    )
    .unwrap();
    let mut tree_pages = BTreeMap::new();
    tree_pages.insert(parent_cid, parent_raw);
    tree_pages.insert(l0_cid.clone(), l0_raw);
    tree_pages.insert(l1_cid, l1_raw);
    let err = verify_manifest(
        &parent_desc,
        &tree_pages,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::ChildKeyRangeMismatch {
            child_page_cid: l0_cid,
        }
    );
    assert!(err.is_publisher_fault());
}

#[test]
fn rejects_exhausted_metadata_budget_before_sibling_lookups_at_leaf_and_internal_levels() {
    // 1. Depth-1 shard (33 objects -> root + leaf_0 + leaf_1): exhaust budget
    //    after root + leaf_0 with leaf_1 absent. Must return BoundsExceeded
    //    (Publisher), not Incomplete, and never request leaf_1.
    let d1_entries = make_entries(DRAFT_V1_LEAF_CAPACITY + 1);
    let d1_root_obj = d1_entries[0].object_cid().clone();
    let d1 = build_shard(
        ShardFormat::DRAFT_V1,
        d1_entries,
        [d1_root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build depth-1");

    let d1_plan = ShardLayout::DRAFT_V1.plan_for(33).unwrap();
    let d1_root_cid = d1.descriptor().manifest_root().clone();
    let d1_leaf0_cid = d1.manifest().ordered_pages()[0].cid().clone();
    let d1_leaf1_cid = d1.manifest().ordered_pages()[1].cid().clone();
    let d1_root_len = d1.manifest().pages()[&d1_root_cid].len();
    let d1_leaf0_len = d1.manifest().pages()[&d1_leaf0_cid].len();
    let d1_limit = d1_root_len + d1_leaf0_len;
    let d1_expected_actual = d1_limit as u64 + d1_plan.min_page_bytes(0, 1) as u64;

    let d1_requested = RefCell::new(Vec::new());
    let d1_lookup = FnManifestPageLookup(|cid: &Cid| {
        d1_requested.borrow_mut().push(cid.clone());
        if cid == &d1_leaf1_cid {
            None
        } else {
            d1.manifest().pages().get(cid).cloned()
        }
    });
    let d1_bounds = ShardBounds {
        max_manifest_metadata_bytes: d1_limit,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let err = verify_manifest(
        d1.descriptor(),
        &d1_lookup,
        &d1_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestMetadataBytes,
            actual: d1_expected_actual,
            limit: d1_limit as u64,
        }
    );
    assert!(err.is_publisher_fault());
    assert_eq!(*d1_requested.borrow(), vec![d1_root_cid, d1_leaf0_cid]);

    // 2. Depth-2 shard (257 objects -> root + 2 level-1 internal pages + 9 leaves):
    //    exhaust budget after root + l1_0 with l1_1 and all leaves absent.
    //    Must never request l1_1 or any leaf.
    let d2_count = DRAFT_V1_LEAF_CAPACITY * DRAFT_V1_INTERNAL_FANOUT + 1;
    let d2_entries = make_entries(d2_count);
    let d2_root_obj = d2_entries[0].object_cid().clone();
    let d2 = build_shard(
        ShardFormat::DRAFT_V1,
        d2_entries,
        [d2_root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build depth-2");

    let d2_plan = ShardLayout::DRAFT_V1.plan_for(d2_count as u64).unwrap();
    let d2_root_cid = d2.descriptor().manifest_root().clone();
    // ordered_pages: 9 leaves (0..9), 2 level-1 internal pages (9..11), 1 root (11)
    let d2_l1_0_cid = d2.manifest().ordered_pages()[9].cid().clone();
    let d2_l1_1_cid = d2.manifest().ordered_pages()[10].cid().clone();
    let d2_root_len = d2.manifest().pages()[&d2_root_cid].len();
    let d2_l1_0_len = d2.manifest().pages()[&d2_l1_0_cid].len();
    let projected_after_l1_0 = (d2_root_len + d2_l1_0_len) as u128
        + d2_plan.min_page_bytes(1, 1)
        + d2_plan.min_metadata_bytes_up_to_level(0);
    let d2_limit = (projected_after_l1_0 - 1) as usize;
    // Confirm the budget passes after root alone so l1_0 is actually visited.
    assert!((d2_root_len as u128) + d2_plan.min_metadata_bytes_up_to_level(1) <= d2_limit as u128);

    let d2_requested = RefCell::new(Vec::new());
    let d2_lookup = FnManifestPageLookup(|cid: &Cid| {
        d2_requested.borrow_mut().push(cid.clone());
        if cid == &d2_root_cid || cid == &d2_l1_0_cid {
            d2.manifest().pages().get(cid).cloned()
        } else {
            None
        }
    });
    let d2_bounds = ShardBounds {
        max_manifest_metadata_bytes: d2_limit,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let err = verify_manifest(
        d2.descriptor(),
        &d2_lookup,
        &d2_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestMetadataBytes,
            actual: projected_after_l1_0 as u64,
            limit: d2_limit as u64,
        }
    );
    assert!(err.is_publisher_fault());
    assert!(!d2_requested.borrow().contains(&d2_l1_1_cid));
    assert_eq!(*d2_requested.borrow(), vec![d2_root_cid, d2_l1_0_cid]);
}

#[test]
fn mismatched_page_descriptor_version_is_publisher_fault_in_tree_and_policy_gap_standalone() {
    let future_version = ShardDescriptorVersion::from_u8(0x82);

    // 1. Single-leaf root declaring 0x82 beneath 0x81 descriptor.
    let single_entries = make_entries(3);
    let single_root_obj = single_entries[0].object_cid().clone();
    let single = build_shard(
        ShardFormat::DRAFT_V1,
        single_entries,
        [single_root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build single");
    let mut bad_leaf_raw = single.manifest().ordered_pages()[0].raw_bytes().to_vec();
    bad_leaf_raw[SHARD_DOMAIN_MAGIC.len()] = future_version.as_u8();
    let bad_leaf_cid = Cid::from_draft_sha256(&bad_leaf_raw);

    // Standalone decode/verify still classifies unknown 0x82 as PolicyGap.
    assert_eq!(
        decode_manifest_page(
            &bad_leaf_raw,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        ),
        Err(ShardError::UnsupportedDescriptorVersion {
            version: future_version,
            reason: UnsupportedVersionReason::Unknown,
        })
    );
    let standalone_err = verify_and_decode_manifest_page(
        &bad_leaf_cid,
        &bad_leaf_raw,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(standalone_err.is_policy_gap());

    // Tree verification under 0x81 descriptor attributes Publisher fault.
    let single_desc = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        bad_leaf_cid.clone(),
        single.descriptor().entry_roots().to_vec(),
        vec![],
        single.descriptor().total_objects(),
        single.descriptor().total_bytes(),
    )
    .unwrap();
    let mut single_pages = BTreeMap::new();
    single_pages.insert(bad_leaf_cid, bad_leaf_raw);
    let tree_leaf_err = verify_manifest(
        &single_desc,
        &single_pages,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        tree_leaf_err,
        ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::DescriptorVersionMismatch {
                expected: ShardDescriptorVersion::DRAFT_V1,
                actual: future_version,
            },
        }
    );
    assert!(tree_leaf_err.is_publisher_fault());

    // 2. Depth-1 internal root declaring 0x82 beneath 0x81 descriptor (0 child lookups).
    let d1_entries = make_entries(DRAFT_V1_LEAF_CAPACITY + 1);
    let d1_root_obj = d1_entries[0].object_cid().clone();
    let d1 = build_shard(
        ShardFormat::DRAFT_V1,
        d1_entries,
        [d1_root_obj],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("build depth-1");
    let mut bad_int_raw = d1.manifest().pages()[d1.descriptor().manifest_root()].clone();
    bad_int_raw[SHARD_DOMAIN_MAGIC.len()] = future_version.as_u8();
    let bad_int_cid = Cid::from_draft_sha256(&bad_int_raw);

    let standalone_int_err = verify_and_decode_manifest_page(
        &bad_int_cid,
        &bad_int_raw,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(standalone_int_err.is_policy_gap());

    let d1_bad_desc = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        bad_int_cid.clone(),
        d1.descriptor().entry_roots().to_vec(),
        vec![],
        d1.descriptor().total_objects(),
        d1.descriptor().total_bytes(),
    )
    .unwrap();
    let child_lookups = RefCell::new(0usize);
    let int_lookup = FnManifestPageLookup(|cid: &Cid| {
        if cid == &bad_int_cid {
            Some(bad_int_raw.clone())
        } else {
            *child_lookups.borrow_mut() += 1;
            None
        }
    });
    let tree_int_err = verify_manifest(
        &d1_bad_desc,
        &int_lookup,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        tree_int_err,
        ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::DescriptorVersionMismatch {
                expected: ShardDescriptorVersion::DRAFT_V1,
                actual: future_version,
            },
        }
    );
    assert!(tree_int_err.is_publisher_fault());
    assert_eq!(*child_lookups.borrow(), 0);
}

#[test]
fn encode_manifest_page_revalidates_tightened_bounds_matching_decode() {
    let cid_a = sample_cid("tight-a");
    let cid_b = sample_cid("tight-b");
    let (lo, hi) = if cid_a < cid_b {
        (cid_a, cid_b)
    } else {
        (cid_b, cid_a)
    };

    // 1. Leaf constructed with default bounds (100-byte entry) must fail encode
    //    under tightened max_raw_object_bytes = 50, matching decode.
    let leaf = ManifestLeafPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        vec![ManifestEntry::new(lo.clone(), 100).unwrap()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let leaf_page = ManifestPage::Leaf(leaf);
    let default_leaf_raw = encode_manifest_page(
        &leaf_page,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let tight_obj_bounds = ShardBounds {
        max_raw_object_bytes: 50,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let expected_leaf_err = ShardError::BoundsExceeded {
        kind: ShardBoundKind::RawObjectBytes,
        actual: 100,
        limit: 50,
    };
    assert_eq!(
        encode_manifest_page(&leaf_page, &tight_obj_bounds, FormatPolicy::AllowDraft),
        Err(expected_leaf_err.clone())
    );
    assert_eq!(
        decode_manifest_page(
            &default_leaf_raw,
            &tight_obj_bounds,
            FormatPolicy::AllowDraft
        ),
        Err(expected_leaf_err)
    );

    // 2. Internal page constructed with tree_level = 2 and 100-byte children
    //    must fail encode under tightened max_manifest_depth = 1 and under
    //    tightened max_raw_object_bytes = 50, matching decode.
    let internal = ManifestInternalPage::new(
        ShardDescriptorVersion::DRAFT_V1,
        2,
        vec![
            ManifestChildRef::new(
                sample_cid("child-0"),
                lo.clone(),
                lo.clone(),
                1,
                100,
                ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
            )
            .unwrap(),
            ManifestChildRef::new(
                sample_cid("child-1"),
                hi.clone(),
                hi.clone(),
                1,
                100,
                ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes,
            )
            .unwrap(),
        ],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let internal_page = ManifestPage::Internal(internal);
    let default_int_raw = encode_manifest_page(
        &internal_page,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let tight_depth_bounds = ShardBounds {
        max_manifest_depth: 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let expected_depth_err = ShardError::BoundsExceeded {
        kind: ShardBoundKind::ManifestDepth,
        actual: 2,
        limit: 1,
    };
    assert_eq!(
        encode_manifest_page(
            &internal_page,
            &tight_depth_bounds,
            FormatPolicy::AllowDraft
        ),
        Err(expected_depth_err.clone())
    );
    assert_eq!(
        decode_manifest_page(
            &default_int_raw,
            &tight_depth_bounds,
            FormatPolicy::AllowDraft
        ),
        Err(expected_depth_err)
    );

    let enc_obj_err =
        encode_manifest_page(&internal_page, &tight_obj_bounds, FormatPolicy::AllowDraft)
            .unwrap_err();
    let dec_obj_err = decode_manifest_page(
        &default_int_raw,
        &tight_obj_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(enc_obj_err, dec_obj_err);
    assert!(matches!(enc_obj_err, ShardError::InvalidTotals { .. }));
    assert!(enc_obj_err.is_publisher_fault());

    // 3. Exact tightened bounds that still accommodate both pages round-trip cleanly.
    let exact_bounds = ShardBounds {
        max_raw_object_bytes: 100,
        max_manifest_depth: 2,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let rt_leaf = encode_manifest_page(&leaf_page, &exact_bounds, FormatPolicy::AllowDraft)
        .expect("leaf encodes under exact bounds");
    assert_eq!(
        decode_manifest_page(&rt_leaf, &exact_bounds, FormatPolicy::AllowDraft).unwrap(),
        leaf_page
    );
    let rt_int = encode_manifest_page(&internal_page, &exact_bounds, FormatPolicy::AllowDraft)
        .expect("internal encodes under exact bounds");
    assert_eq!(
        decode_manifest_page(&rt_int, &exact_bounds, FormatPolicy::AllowDraft).unwrap(),
        internal_page
    );
}

#[test]
fn verify_and_decode_shard_descriptor_enforces_peer_integrity_before_parsing() {
    let expected_sid = ShardId::from_draft_sha256(b"genuine-descriptor-bytes");

    // Malformed (invalid magic, unsupported version 0x82, truncated) AND CID-mismatched
    // must report IntegrityMismatch (Peer) rather than MalformedEncoding or PolicyGap.
    let corrupt_bytes = b"\x81NOTSHARD\x82\xff\x00";
    let err = verify_and_decode_shard_descriptor(
        &expected_sid,
        corrupt_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        err,
        ShardError::IntegrityMismatch {
            expected: expected_sid.as_cid().clone(),
            actual: Cid::from_draft_sha256(corrupt_bytes),
        }
    );
    assert!(err.is_peer_fault());

    // Oversized malformed descriptor bytes fail pre-hash with RawRecordTooLarge (Peer).
    let tiny_bounds = ShardBounds {
        max_descriptor_bytes: 4,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let oversize_err = verify_and_decode_shard_descriptor(
        &expected_sid,
        corrupt_bytes,
        &tiny_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        oversize_err,
        ShardError::RawRecordTooLarge {
            kind: ShardBoundKind::DescriptorBytes,
            actual: corrupt_bytes.len(),
            limit: 4,
        }
    );
    assert!(oversize_err.is_peer_fault());
}

#[test]
fn shard_id_rejects_draft_sha512_on_construction_and_verification() {
    let entries = make_entries(3);
    let root = entries[0].object_cid().clone();
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries.clone(),
        [root.clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid draft-sha256 shard");

    // Construction rejects draft-sha512 ShardId per draft-shard-v0 §4.2.
    let construct_err = ShardId::from_descriptor_bytes(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA512,
        built.descriptor_bytes(),
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        construct_err,
        ShardError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::DRAFT_SHA512,
        }
    );
    assert!(construct_err.is_policy_gap());

    let build_err = build_shard(
        ShardFormat {
            hash_algorithm: HashAlgorithm::DRAFT_SHA512,
            ..ShardFormat::DRAFT_V1
        },
        entries,
        [root],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        build_err,
        ShardError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::DRAFT_SHA512,
        }
    );
    assert!(build_err.is_policy_gap());

    // Verification rejects a pre-constructed draft-sha512 ShardId even when its
    // SHA-512 digest matches the descriptor bytes.
    let sha512_sid = ShardId::from_cid(Cid::from_draft_sha512(built.descriptor_bytes()));
    let verify_err = sha512_sid
        .verify_raw_bytes_within_bounds(
            built.descriptor_bytes(),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_err();
    assert_eq!(
        verify_err,
        ShardError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::DRAFT_SHA512,
        }
    );
    assert!(verify_err.is_policy_gap());

    let decode_err = verify_and_decode_shard_descriptor(
        &sha512_sid,
        built.descriptor_bytes(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(
        decode_err,
        ShardError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::DRAFT_SHA512,
        }
    );
    assert!(decode_err.is_policy_gap());

    // Existing SHA-256 ShardId verifies cleanly, and ordinary SHA-512 edition
    // object CIDs remain valid inside shard manifests.
    assert_eq!(
        verify_and_decode_shard_descriptor(
            built.shard_id(),
            built.descriptor_bytes(),
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        ),
        Ok(built.descriptor().clone())
    );
    let sha512_obj_cid = Cid::from_draft_sha512(b"sha512-edition-object");
    let sha512_entry = ManifestEntry::new(sha512_obj_cid.clone(), 21).unwrap();
    let mixed_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [sha512_entry],
        [sha512_obj_cid],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("draft-sha256 shard carrying a draft-sha512 edition object CID");
    assert_eq!(
        mixed_shard.shard_id().as_cid().hash_algorithm(),
        HashAlgorithm::DRAFT_SHA256
    );
}
