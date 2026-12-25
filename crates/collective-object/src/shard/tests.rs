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
    ShardLayoutViolation, ShardOverflowField, ShardRecordKind, UnsupportedVersionReason,
    build_manifest, build_shard, decode_manifest_page, decode_shard_descriptor,
    encode_manifest_page, encode_shard_descriptor, verify_and_decode_manifest_page,
    verify_and_decode_shard_descriptor, verify_manifest, verify_manifest_entry_bytes,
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
