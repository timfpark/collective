use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use collective_object::{
    BoundKind, BuiltShard, Cid, CidVersion, CompressionCodec, EnvelopeVersion, FormatPolicy,
    HashAlgorithm, ManifestEntry, ObjectBounds, ObjectEnvelope, ObjectError, ObjectKey,
    SHARD_DOMAIN_MAGIC, ShardBoundKind, ShardBounds, ShardDescriptor, ShardDescriptorVersion,
    ShardError, ShardFormat, ShardId, WriteEncryption, build_shard, canonicalize_links,
    decode_envelope, encode_envelope, encode_object, encode_uvarint,
    verify_and_decode_shard_descriptor,
};
use collective_runtime::BoxFuture;
use collective_storage::{
    CompletenessStatus, EditionCoverageError, EditionCoverageFault, FnRawObjectLookup, LocalStore,
    LocalStoreError, MemoryLocalStore, MetadataNamespace, ShardInventoryStatus,
    ShardStructuralStatus, ShardVerificationError, ShardVerificationFault, StorageUsage,
    inspect_link_graph_with_policy, verify_edition_coverage, verify_edition_coverage_with_policy,
    verify_shard_inventory, verify_shard_inventory_in_store,
    verify_shard_inventory_in_store_with_policy, verify_shard_inventory_with_policy,
    verify_shard_link_graph, verify_shard_link_graph_with_policy, verify_shard_structural,
    verify_shard_structural_in_store, verify_shard_structural_in_store_with_policy,
    verify_shard_structural_with_policy,
};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("contract double future unexpectedly returned Poll::Pending"),
    }
}

/// Builds a canonical `draft-object-v0` object with exact raw byte length
/// `exact_raw_bytes` and encrypted opaque payload (host never sees keys).
fn make_encrypted_sized_object(
    links: impl IntoIterator<Item = Cid>,
    exact_raw_bytes: usize,
    seed: u8,
) -> (Cid, Vec<u8>) {
    let canonical_links = canonicalize_links(links);
    let key = ObjectKey::from_array([seed; 32]);
    let nonce = [seed.wrapping_add(0x41); 16];
    let probe = encode_object(
        &canonical_links,
        &[],
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 { key: &key, nonce },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("probe encrypted object must encode");
    assert!(
        exact_raw_bytes >= probe.raw_bytes().len(),
        "exact_raw_bytes ({exact_raw_bytes}) smaller than minimum encrypted framing ({})",
        probe.raw_bytes().len()
    );
    let entity_len = exact_raw_bytes - probe.raw_bytes().len();
    let entity = vec![seed; entity_len];
    let encoded = encode_object(
        &canonical_links,
        &entity,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 { key: &key, nonce },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("sized encrypted object must encode");
    let (cid, raw) = encoded.into_parts();
    assert_eq!(raw.len(), exact_raw_bytes);
    (cid, raw)
}

fn make_plain_object(links: impl IntoIterator<Item = Cid>, payload: &[u8]) -> (Cid, Vec<u8>) {
    let env = ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        canonicalize_links(links),
        payload.to_vec(),
    )
    .expect("valid canonical envelope");
    let raw = encode_envelope(&env);
    let cid = Cid::from_draft_sha256(&raw);
    (cid, raw)
}

fn build_draft_shard(
    objects: &[(&Cid, &Vec<u8>)],
    entry_roots: impl IntoIterator<Item = Cid>,
    stop_boundaries: impl IntoIterator<Item = Cid>,
) -> BuiltShard {
    let entries: Vec<ManifestEntry> = objects
        .iter()
        .map(|(cid, raw)| ManifestEntry::from_raw_slice((*cid).clone(), raw).unwrap())
        .collect();
    build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        entry_roots,
        stop_boundaries,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid draft shard must build")
}

fn store_objects(store: &MemoryLocalStore, objects: &[(&Cid, &Vec<u8>)]) {
    for (cid, raw) in objects {
        block_on_ready(store.put_object(cid, Arc::from(raw.as_slice()))).unwrap();
    }
}

/// Non-conforming `LocalStore` double that returns raw bytes from `get_object`
/// without validating CID integrity internally, used to prove store-read
/// verification classifies bad local bytes strictly as local corruption.
struct UncheckedLocalStore {
    objects: BTreeMap<Cid, Arc<[u8]>>,
}

impl LocalStore for UncheckedLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        Box::pin(async move {
            self.objects
                .get(cid)
                .cloned()
                .ok_or(LocalStoreError::UnavailableLocally)
        })
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move { Ok(self.objects.contains_key(cid)) })
    }

    fn is_object_durable<'a>(
        &'a self,
        _cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn put_object<'a>(
        &'a self,
        _cid: &'a Cid,
        _bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn delete_object<'a>(&'a self, _cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        Box::pin(async move {
            self.objects
                .get(cid)
                .map(|b| b.len() as u64)
                .ok_or(LocalStoreError::UnavailableLocally)
        })
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        Box::pin(async move { Ok(self.objects.keys().cloned().collect()) })
    }

    fn get_metadata<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
        _key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn put_metadata<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
        _key: &'a [u8],
        _value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn delete_metadata<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
        _key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn list_metadata_keys<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn is_metadata_durable<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
        _key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn metadata_size<'a>(
        &'a self,
        _namespace: &'a MetadataNamespace,
        _key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn pin_object<'a>(&'a self, _cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn unpin_object<'a>(&'a self, _cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Err(LocalStoreError::Io("read-only test store".into())) })
    }

    fn is_pinned<'a>(&'a self, _cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        Box::pin(async { Ok(BTreeSet::new()) })
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        Box::pin(async {
            Ok(StorageUsage {
                budget_bytes: u64::MAX,
                durable_object_bytes: 0,
                durable_metadata_bytes: 0,
                live_object_bytes: 0,
                live_metadata_bytes: 0,
                volatile_object_bytes: 0,
                volatile_metadata_bytes: 0,
                pinned_object_bytes: 0,
                durable_pinned_object_bytes: 0,
                pinned_count: 0,
                has_unflushed_changes: false,
            })
        })
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn adr0014_seven_object_dag_diamond_walkthrough_and_dishonest_s2_bad() {
    // Exact ADR 0014 7-object DAG-diamond walkthrough (9,300 unique raw bytes,
    // encrypted payloads; host never holds decryption keys):
    //   R1 (500 B) -> [N1, N2]
    //   N1 (400 B) -> [D, L1, L2]
    //   N2 (400 B) -> [D, L3]
    //   L1 (2000 B), L2 (2000 B), D (1000 B), L3 (3000 B)
    let (cid_d, raw_d) = make_encrypted_sized_object([], 1000, 0x01);
    let (cid_l1, raw_l1) = make_encrypted_sized_object([], 2000, 0x02);
    let (cid_l2, raw_l2) = make_encrypted_sized_object([], 2000, 0x03);
    let (cid_l3, raw_l3) = make_encrypted_sized_object([], 3000, 0x04);
    let (cid_n1, raw_n1) =
        make_encrypted_sized_object([cid_d.clone(), cid_l1.clone(), cid_l2.clone()], 400, 0x05);
    let (cid_n2, raw_n2) = make_encrypted_sized_object([cid_d.clone(), cid_l3.clone()], 400, 0x06);
    let (cid_r1, raw_r1) = make_encrypted_sized_object([cid_n1.clone(), cid_n2.clone()], 500, 0x07);

    // Shard S1 (Host Oak): 5 objects, 5,900 B, entry_roots=[R1], stop_boundaries=[N2]
    let s1 = build_draft_shard(
        &[
            (&cid_d, &raw_d),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
            (&cid_n1, &raw_n1),
            (&cid_r1, &raw_r1),
        ],
        [cid_r1.clone()],
        [cid_n2.clone()],
    );
    assert_eq!(s1.descriptor().total_objects(), 5);
    assert_eq!(s1.descriptor().total_bytes(), 5900);

    // Shard S2 (Host Cedar): 3 objects, 4,400 B, entry_roots=[N2], stop_boundaries=[]
    let s2 = build_draft_shard(
        &[(&cid_d, &raw_d), (&cid_l3, &raw_l3), (&cid_n2, &raw_n2)],
        [cid_n2.clone()],
        [],
    );
    assert_eq!(s2.descriptor().total_objects(), 3);
    assert_eq!(s2.descriptor().total_bytes(), 4400);

    // Host Oak holds ONLY S1's 5 objects (N2 is absent locally).
    let oak_store = MemoryLocalStore::unlimited();
    store_objects(
        &oak_store,
        &[
            (&cid_d, &raw_d),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
            (&cid_n1, &raw_n1),
            (&cid_r1, &raw_r1),
        ],
    );

    let s1_inv = block_on_ready(verify_shard_inventory_in_store(
        s1.descriptor(),
        s1.manifest().pages(),
        &oak_store,
    ))
    .unwrap();
    assert_eq!(s1_inv.status(), &ShardInventoryStatus::Complete);
    assert!(s1_inv.is_complete());
    assert_eq!(s1_inv.verified_objects().len(), 5);
    assert_eq!(s1_inv.verified_bytes(), 5900);
    assert_eq!(s1_inv.fault_attribution(), None);

    let s1_struct = block_on_ready(verify_shard_structural_in_store(
        s1.descriptor(),
        s1.manifest().pages(),
        &oak_store,
    ))
    .unwrap();
    assert_eq!(
        s1_struct.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![cid_n2.clone()],
        }
    );
    assert!(s1_struct.is_structurally_complete());
    assert_eq!(s1_struct.status.boundaries(), std::slice::from_ref(&cid_n2));
    assert_eq!(s1_struct.boundaries, BTreeSet::from([cid_n2.clone()]));
    assert_eq!(
        s1_struct.reachable_present,
        BTreeSet::from([
            cid_r1.clone(),
            cid_n1.clone(),
            cid_d.clone(),
            cid_l1.clone(),
            cid_l2.clone(),
        ])
    );

    // Pure path proves stop_boundary N2 is NEVER queried during inventory or structural checks.
    let mut s1_map = BTreeMap::new();
    s1_map.insert(cid_d.clone(), raw_d.clone());
    s1_map.insert(cid_l1.clone(), raw_l1.clone());
    s1_map.insert(cid_l2.clone(), raw_l2.clone());
    s1_map.insert(cid_n1.clone(), raw_n1.clone());
    s1_map.insert(cid_r1.clone(), raw_r1.clone());
    let lookups = AtomicUsize::new(0);
    let counting = FnRawObjectLookup(|cid: &Cid| {
        assert_ne!(cid, &cid_n2, "stop_boundary N2 must never be looked up");
        lookups.fetch_add(1, Ordering::Relaxed);
        Ok(s1_map.get(cid).cloned())
    });
    let pure_s1 =
        verify_shard_structural(s1.descriptor(), s1.manifest().pages(), &counting).unwrap();
    assert_eq!(pure_s1.status, s1_struct.status);
    assert_eq!(lookups.load(Ordering::Relaxed), 5);

    // Host Cedar holds S2 (shared diamond D + L3 + N2).
    let cedar_store = MemoryLocalStore::unlimited();
    store_objects(
        &cedar_store,
        &[(&cid_d, &raw_d), (&cid_l3, &raw_l3), (&cid_n2, &raw_n2)],
    );
    let s2_struct = block_on_ready(verify_shard_structural_in_store(
        s2.descriptor(),
        s2.manifest().pages(),
        &cedar_store,
    ))
    .unwrap();
    assert_eq!(s2_struct.status, ShardStructuralStatus::CompleteCopy);
    assert!(s2_struct.status.is_complete_copy());
    assert!(s2_struct.boundaries.is_empty());

    // Host Oak also acquires S2 (D stored once; 9,300 total object bytes on disk).
    store_objects(&oak_store, &[(&cid_l3, &raw_l3), (&cid_n2, &raw_n2)]);
    assert_eq!(oak_store.usage_snapshot().live_object_bytes, 9300);
    assert!(
        block_on_ready(verify_shard_structural_in_store(
            s2.descriptor(),
            s2.manifest().pages(),
            &oak_store,
        ))
        .unwrap()
        .is_structurally_complete()
    );

    // Header-only edition coverage for R1 across {S1, S2}.
    let cov_r1 = verify_edition_coverage(&cid_r1, [s1.descriptor(), s2.descriptor()]).unwrap();
    assert_eq!(cov_r1.edition_root, cid_r1);
    assert_eq!(cov_r1.shard_count, 2);
    assert_eq!(cov_r1.root_shard_indices, vec![0]);
    assert_eq!(cov_r1.topological_order, vec![0, 1]);
    assert_eq!(
        cov_r1.entry_roots,
        BTreeSet::from([cid_r1.clone(), cid_n2.clone()])
    );
    assert_eq!(cov_r1.stop_boundaries, BTreeSet::from([cid_n2.clone()]));
    assert_eq!(cov_r1.handoff_edges.get(&0), Some(&BTreeSet::from([1])));

    // Edit R1 -> R2 touching only L1 -> L1' (2,100 B): S2 keeps exact same ShardId!
    let (cid_l1_prime, raw_l1_prime) = make_encrypted_sized_object([], 2100, 0x12);
    let (cid_n1_prime, raw_n1_prime) = make_encrypted_sized_object(
        [cid_d.clone(), cid_l1_prime.clone(), cid_l2.clone()],
        400,
        0x15,
    );
    let (cid_r2, raw_r2) =
        make_encrypted_sized_object([cid_n1_prime.clone(), cid_n2.clone()], 500, 0x17);

    let s1_prime = build_draft_shard(
        &[
            (&cid_d, &raw_d),
            (&cid_l1_prime, &raw_l1_prime),
            (&cid_l2, &raw_l2),
            (&cid_n1_prime, &raw_n1_prime),
            (&cid_r2, &raw_r2),
        ],
        [cid_r2.clone()],
        [cid_n2.clone()],
    );
    let s2_rebuilt = build_draft_shard(
        &[(&cid_d, &raw_d), (&cid_l3, &raw_l3), (&cid_n2, &raw_n2)],
        [cid_n2.clone()],
        [],
    );
    assert_eq!(s2.shard_id(), s2_rebuilt.shard_id());
    assert_ne!(s1.shard_id(), s1_prime.shard_id());
    assert_eq!(s1_prime.descriptor().total_bytes(), 6000);
    let cov_r2 =
        verify_edition_coverage(&cid_r2, [s1_prime.descriptor(), s2.descriptor()]).unwrap();
    assert_eq!(cov_r2.shard_count, 2);

    // Dishonest S2_bad silently omitting L3 (M2_bad = [(D, 1000), (N2, 400)], stop=[]).
    let s2_bad = build_draft_shard(
        &[(&cid_d, &raw_d), (&cid_n2, &raw_n2)],
        [cid_n2.clone()],
        [],
    );
    assert_eq!(s2_bad.descriptor().total_objects(), 2);
    assert_eq!(s2_bad.descriptor().total_bytes(), 1400);

    // S2_bad PASSES inventory completeness (both D and N2 match CID + raw_byte_length)!
    let bad_inv_store = block_on_ready(verify_shard_inventory_in_store(
        s2_bad.descriptor(),
        s2_bad.manifest().pages(),
        &cedar_store,
    ))
    .unwrap();
    assert_eq!(bad_inv_store.status(), &ShardInventoryStatus::Complete);

    let mut s2_bad_map = BTreeMap::new();
    s2_bad_map.insert(cid_d.clone(), raw_d.clone());
    s2_bad_map.insert(cid_n2.clone(), raw_n2.clone());
    let bad_inv_pure =
        verify_shard_inventory(s2_bad.descriptor(), s2_bad.manifest().pages(), &s2_bad_map)
            .unwrap();
    assert_eq!(bad_inv_pure.status(), &ShardInventoryStatus::Complete);

    // S2_bad is REJECTED as a Publisher fault during structural completeness!
    let bad_struct_store = block_on_ready(verify_shard_structural_in_store(
        s2_bad.descriptor(),
        s2_bad.manifest().pages(),
        &cedar_store,
    ))
    .unwrap_err();
    assert_eq!(
        bad_struct_store,
        ShardVerificationError::OmittedChild {
            parent: cid_n2.clone(),
            child: cid_l3.clone(),
        }
    );
    assert_eq!(
        bad_struct_store.fault_attribution(),
        ShardVerificationFault::Publisher
    );
    assert!(bad_struct_store.is_publisher_fault());
    assert!(bad_struct_store.should_quarantine_shard());

    let bad_struct_pure =
        verify_shard_structural(s2_bad.descriptor(), s2_bad.manifest().pages(), &s2_bad_map)
            .unwrap_err();
    assert_eq!(bad_struct_pure, bad_struct_store);

    // If publisher instead declares stop_boundaries = [L3], S2_stopped is a valid smaller shard,
    // and header-only edition coverage over {S1, S2_stopped} rejects missing handoff for L3!
    let s2_stopped = build_draft_shard(
        &[(&cid_d, &raw_d), (&cid_n2, &raw_n2)],
        [cid_n2.clone()],
        [cid_l3.clone()],
    );
    let stopped_struct = block_on_ready(verify_shard_structural_in_store(
        s2_stopped.descriptor(),
        s2_stopped.manifest().pages(),
        &cedar_store,
    ))
    .unwrap();
    assert_eq!(
        stopped_struct.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![cid_l3.clone()],
        }
    );
    let missing_handoff =
        verify_edition_coverage(&cid_r1, [s1.descriptor(), s2_stopped.descriptor()]).unwrap_err();
    assert_eq!(
        missing_handoff,
        EditionCoverageError::MissingBoundaryHandoffs {
            missing: vec![cid_l3.clone()],
        }
    );
    assert_eq!(
        missing_handoff.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(missing_handoff.is_covering_rejected());
    assert!(!missing_handoff.is_invalid_shard());
    assert!(!missing_handoff.should_quarantine_shard());
    assert!(
        !missing_handoff
            .fault_attribution()
            .should_quarantine_shard()
    );

    // Valid constituent shard S2_stopped remains eligible for reuse once paired with S3 covering L3!
    let s3_l3 = build_draft_shard(&[(&cid_l3, &raw_l3)], [cid_l3.clone()], []);
    let cov_r1_three = verify_edition_coverage(
        &cid_r1,
        [s1.descriptor(), s2_stopped.descriptor(), s3_l3.descriptor()],
    )
    .unwrap();
    assert_eq!(cov_r1_three.shard_count, 3);
    assert_eq!(cov_r1_three.topological_order, vec![0, 1, 2]);
}

#[test]
fn multi_page_manifest_missing_pages_and_single_root_degenerate_equivalence() {
    // Build a 40-object shard (39 leaves + 1 root -> depth 1, 2 leaf pages + 1 internal root)
    // plus one stop boundary.
    let (cid_stop, _raw_stop) = make_plain_object([], b"external-stop-boundary");
    let mut leaves: Vec<(Cid, Vec<u8>)> = (0u8..39)
        .map(|i| make_plain_object([], &[0xA0, i, i.wrapping_mul(3)]))
        .collect();
    let mut root_links: Vec<Cid> = leaves.iter().map(|(c, _)| c.clone()).collect();
    root_links.push(cid_stop.clone());
    let (cid_root, raw_root) = make_plain_object(root_links, b"multi-page-root");

    let mut all_objs: Vec<(Cid, Vec<u8>)> = vec![(cid_root.clone(), raw_root)];
    all_objs.append(&mut leaves);
    let refs: Vec<(&Cid, &Vec<u8>)> = all_objs.iter().map(|(c, r)| (c, r)).collect();
    let shard = build_draft_shard(&refs, [cid_root.clone()], [cid_stop.clone()]);
    assert_eq!(shard.manifest().depth(), 1);
    assert_eq!(shard.manifest().pages().len(), 3);

    let obj_map: BTreeMap<Cid, Vec<u8>> = all_objs.iter().cloned().collect();

    // Missing manifest root page -> Incomplete { missing_manifest_pages: [manifest_root] },
    // zero object lookups performed.
    let empty_pages = BTreeMap::<Cid, Vec<u8>>::new();
    let lookup_count = AtomicUsize::new(0);
    let counting = FnRawObjectLookup(|cid: &Cid| {
        lookup_count.fetch_add(1, Ordering::Relaxed);
        Ok(obj_map.get(cid).cloned())
    });
    let miss_root_inv =
        verify_shard_inventory(shard.descriptor(), &empty_pages, &counting).unwrap();
    assert_eq!(
        miss_root_inv.status().missing_manifest_pages(),
        std::slice::from_ref(shard.descriptor().manifest_root())
    );
    assert!(miss_root_inv.manifest().is_none());
    assert_eq!(
        miss_root_inv.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(lookup_count.load(Ordering::Relaxed), 0);

    // Missing one leaf manifest page -> Incomplete { missing_manifest_pages: [leaf_0] } in
    // both inventory and structural checks, zero object lookups.
    let leaf_0_cid = shard.manifest().ordered_pages()[0].cid().clone();
    let mut partial_pages = shard.manifest().pages().clone();
    partial_pages.remove(&leaf_0_cid);
    let miss_leaf_struct =
        verify_shard_structural(shard.descriptor(), &partial_pages, &counting).unwrap();
    assert_eq!(
        miss_leaf_struct.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: vec![leaf_0_cid.clone()],
            missing_objects: Vec::new(),
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: Vec::new(),
        }
    );
    assert_eq!(
        miss_leaf_struct.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(lookup_count.load(Ordering::Relaxed), 0);

    // Complete multi-page manifest + objects -> WholeShard, matching single-root
    // inspect_link_graph_with_policy identically!
    let full_struct =
        verify_shard_structural(shard.descriptor(), shard.manifest().pages(), &obj_map).unwrap();
    assert_eq!(
        full_struct.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![cid_stop.clone()],
        }
    );

    let env_map: BTreeMap<Cid, ObjectEnvelope> = obj_map
        .iter()
        .map(|(cid, raw)| {
            (
                cid.clone(),
                decode_envelope(raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft)
                    .unwrap(),
            )
        })
        .collect();
    let stop_set = BTreeSet::from([cid_stop.clone()]);
    let single_root_report = inspect_link_graph_with_policy(
        &cid_root,
        Some(&stop_set),
        &env_map,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(
        full_struct.to_completeness_status(),
        single_root_report.status
    );
    assert_eq!(
        full_struct.reachable_present,
        single_root_report.reachable_present
    );
    assert_eq!(full_struct.boundaries, single_root_report.boundaries);
    assert_eq!(
        full_struct.unknown_children,
        single_root_report.unknown_children
    );

    // Degenerate equivalence also holds for Incomplete when one leaf is removed.
    let removed_leaf = all_objs[1].0.clone();
    let mut partial_obj_map = obj_map.clone();
    partial_obj_map.remove(&removed_leaf);
    let mut partial_env_map = env_map.clone();
    partial_env_map.remove(&removed_leaf);

    let shard_inc = verify_shard_structural(
        shard.descriptor(),
        shard.manifest().pages(),
        &partial_obj_map,
    )
    .unwrap();
    let graph_inc = inspect_link_graph_with_policy(
        &cid_root,
        Some(&stop_set),
        &partial_env_map,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(shard_inc.to_completeness_status(), graph_inc.status);
    assert_eq!(shard_inc.reachable_present, graph_inc.reachable_present);
    assert_eq!(shard_inc.boundaries, graph_inc.boundaries);
}

#[test]
fn edition_coverage_single_root_multi_root_extraneous_missing_and_cyclic_handoff() {
    // 1. Valid single-shard covering + duplicate descriptor deduplication.
    let (cid_leaf, raw_leaf) = make_plain_object([], b"single-leaf");
    let (cid_single_root, raw_single_root) = make_plain_object([cid_leaf.clone()], b"single-root");
    let single = build_draft_shard(
        &[(&cid_single_root, &raw_single_root), (&cid_leaf, &raw_leaf)],
        [cid_single_root.clone()],
        [],
    );
    let cov_single =
        verify_edition_coverage(&cid_single_root, [single.descriptor(), single.descriptor()])
            .unwrap();
    assert_eq!(cov_single.shard_count, 1);
    assert_eq!(cov_single.topological_order, vec![0]);
    assert!(cov_single.stop_boundaries.is_empty());

    // 2. Empty covering and covering missing edition root -> MissingEditionRoot (CoveringRejected, no shard quarantine).
    let empty_err =
        verify_edition_coverage(&cid_single_root, std::iter::empty::<&ShardDescriptor>())
            .unwrap_err();
    assert_eq!(
        empty_err,
        EditionCoverageError::MissingEditionRoot {
            edition_root: cid_single_root.clone(),
        }
    );
    assert_eq!(
        empty_err.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(empty_err.is_covering_rejected());
    assert!(!empty_err.should_quarantine_shard());

    let wrong_root_err = verify_edition_coverage(&cid_leaf, [single.descriptor()]).unwrap_err();
    assert_eq!(
        wrong_root_err,
        EditionCoverageError::MissingEditionRoot {
            edition_root: cid_leaf.clone(),
        }
    );
    assert!(!wrong_root_err.should_quarantine_shard());

    // 3. Valid multi-root covering: R -> [N1, N2], N1 -> [L1], N2 -> [L2].
    //    S_top owns {R} (stops at [N1, N2]); S_pack owns {N1, N2, L1, L2} (entry_roots=[N1, N2]).
    let (cid_l1, raw_l1) = make_plain_object([], b"mr-l1");
    let (cid_l2, raw_l2) = make_plain_object([], b"mr-l2");
    let (cid_n1, raw_n1) = make_plain_object([cid_l1.clone()], b"mr-n1");
    let (cid_n2, raw_n2) = make_plain_object([cid_l2.clone()], b"mr-n2");
    let (cid_mr_root, raw_mr_root) =
        make_plain_object([cid_n1.clone(), cid_n2.clone()], b"mr-root");

    let s_top = build_draft_shard(
        &[(&cid_mr_root, &raw_mr_root)],
        [cid_mr_root.clone()],
        [cid_n1.clone(), cid_n2.clone()],
    );
    let s_pack = build_draft_shard(
        &[
            (&cid_n1, &raw_n1),
            (&cid_n2, &raw_n2),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
        ],
        [cid_n1.clone(), cid_n2.clone()],
        [],
    );
    let mut mr_objs = BTreeMap::new();
    mr_objs.insert(cid_mr_root.clone(), raw_mr_root.clone());
    mr_objs.insert(cid_n1.clone(), raw_n1.clone());
    mr_objs.insert(cid_n2.clone(), raw_n2.clone());
    mr_objs.insert(cid_l1.clone(), raw_l1.clone());
    mr_objs.insert(cid_l2.clone(), raw_l2.clone());
    assert!(
        verify_shard_structural(s_top.descriptor(), s_top.manifest().pages(), &mr_objs)
            .unwrap()
            .is_structurally_complete()
    );
    assert!(
        verify_shard_structural(s_pack.descriptor(), s_pack.manifest().pages(), &mr_objs)
            .unwrap()
            .is_structurally_complete()
    );
    let cov_mr =
        verify_edition_coverage(&cid_mr_root, [s_pack.descriptor(), s_top.descriptor()]).unwrap();
    assert_eq!(cov_mr.shard_count, 2);
    assert_eq!(cov_mr.root_shard_indices, vec![1]);
    assert_eq!(cov_mr.topological_order, vec![1, 0]);

    // 4. Extraneous standalone shard and extraneous entry_root in a reachable multi-root shard.
    let (cid_extra, raw_extra) = make_plain_object([], b"extraneous-shard");
    let s_extra = build_draft_shard(&[(&cid_extra, &raw_extra)], [cid_extra.clone()], []);
    let extra_err = verify_edition_coverage(
        &cid_mr_root,
        [
            s_top.descriptor(),
            s_pack.descriptor(),
            s_extra.descriptor(),
        ],
    )
    .unwrap_err();
    assert_eq!(
        extra_err,
        EditionCoverageError::ExtraneousEntryRoots {
            extra: vec![cid_extra.clone()],
        }
    );
    assert_eq!(
        extra_err.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(extra_err.is_covering_rejected());
    assert!(!extra_err.should_quarantine_shard());
    assert!(!extra_err.fault_attribution().should_quarantine_shard());

    // Constituent valid shard s_extra remains reusable for its own root.
    assert!(verify_edition_coverage(&cid_extra, [s_extra.descriptor()]).is_ok());

    let s_pack_with_extra_root = build_draft_shard(
        &[
            (&cid_n1, &raw_n1),
            (&cid_n2, &raw_n2),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
            (&cid_extra, &raw_extra),
        ],
        [cid_n1.clone(), cid_n2.clone(), cid_extra.clone()],
        [],
    );
    let extra_root_err = verify_edition_coverage(
        &cid_mr_root,
        [s_top.descriptor(), s_pack_with_extra_root.descriptor()],
    )
    .unwrap_err();
    assert_eq!(
        extra_root_err,
        EditionCoverageError::ExtraneousEntryRoots {
            extra: vec![cid_extra],
        }
    );

    // 5. Detached unreachable cyclic shards {S_x <-> S_y} alongside valid single-shard covering:
    //    union(entry_roots) == {R} union union(stop_boundaries) STILL HOLDS, yet reachability
    //    rejects the detached component as UnreachableShards!
    let (cid_x, raw_x) = make_plain_object([], b"detached-x");
    let (cid_y, raw_y) = make_plain_object([], b"detached-y");
    let s_x = build_draft_shard(&[(&cid_x, &raw_x)], [cid_x.clone()], [cid_y.clone()]);
    let s_y = build_draft_shard(&[(&cid_y, &raw_y)], [cid_y.clone()], [cid_x.clone()]);
    let unreach_err = verify_edition_coverage(
        &cid_single_root,
        [single.descriptor(), s_x.descriptor(), s_y.descriptor()],
    )
    .unwrap_err();
    assert_eq!(
        unreach_err,
        EditionCoverageError::UnreachableShards {
            manifest_roots: canonicalize_links([
                s_x.descriptor().manifest_root().clone(),
                s_y.descriptor().manifest_root().clone(),
            ]),
        }
    );
    assert_eq!(
        unreach_err.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(unreach_err.is_covering_rejected());
    assert!(!unreach_err.should_quarantine_shard());
    assert!(!unreach_err.fault_attribution().should_quarantine_shard());
    // Constituent valid shard `single` remains reusable for its own covering.
    assert!(verify_edition_coverage(&cid_single_root, [single.descriptor()]).is_ok());

    // 6. Multi-root cyclic shard-handoff over a 100% ACYCLIC 7-object Merkle DAG!
    //      R -> [A, B], A -> [C], C -> [E], B -> [D], D -> [F]
    //    Shard C1 owns {R, A, D, F}: entry_roots=[R, D], stop_boundaries=[B, C]
    //    Shard C2 owns {B, C, E}:    entry_roots=[B, C], stop_boundaries=[D]
    //    Both shards are INDIVIDUALLY structurally complete (WholeShard), both are reachable
    //    from R, and union(entry_roots) == {R} union union(stop_boundaries) holds — yet
    //    C1 -> C2 (via B, C) and C2 -> C1 (via D) induce a shard-handoff cycle!
    let (cid_e, raw_e) = make_plain_object([], b"acyclic-E");
    let (cid_f, raw_f) = make_plain_object([], b"acyclic-F");
    let (cid_c, raw_c) = make_plain_object([cid_e.clone()], b"acyclic-C");
    let (cid_d, raw_d) = make_plain_object([cid_f.clone()], b"acyclic-D");
    let (cid_a, raw_a) = make_plain_object([cid_c.clone()], b"acyclic-A");
    let (cid_b, raw_b) = make_plain_object([cid_d.clone()], b"acyclic-B");
    let (cid_r, raw_r) = make_plain_object([cid_a.clone(), cid_b.clone()], b"acyclic-R");

    let c1 = build_draft_shard(
        &[
            (&cid_r, &raw_r),
            (&cid_a, &raw_a),
            (&cid_d, &raw_d),
            (&cid_f, &raw_f),
        ],
        [cid_r.clone(), cid_d.clone()],
        [cid_b.clone(), cid_c.clone()],
    );
    let c2 = build_draft_shard(
        &[(&cid_b, &raw_b), (&cid_c, &raw_c), (&cid_e, &raw_e)],
        [cid_b.clone(), cid_c.clone()],
        [cid_d.clone()],
    );

    let mut acyclic_dag = BTreeMap::new();
    acyclic_dag.insert(cid_r.clone(), raw_r.clone());
    acyclic_dag.insert(cid_a.clone(), raw_a.clone());
    acyclic_dag.insert(cid_b.clone(), raw_b);
    acyclic_dag.insert(cid_c.clone(), raw_c);
    acyclic_dag.insert(cid_d.clone(), raw_d.clone());
    acyclic_dag.insert(cid_e, raw_e);
    acyclic_dag.insert(cid_f.clone(), raw_f.clone());

    // Prove both multi-root shards individually pass structural completeness over the acyclic DAG.
    assert!(
        verify_shard_structural(c1.descriptor(), c1.manifest().pages(), &acyclic_dag)
            .unwrap()
            .status
            .is_whole_shard()
    );
    assert!(
        verify_shard_structural(c2.descriptor(), c2.manifest().pages(), &acyclic_dag)
            .unwrap()
            .status
            .is_whole_shard()
    );

    // Header-only edition coverage MUST reject the cyclic multi-root handoff as
    // CoveringRejected WITHOUT recommending quarantine of valid shards C1 or C2!
    let cyclic_err =
        verify_edition_coverage(&cid_r, [c1.descriptor(), c2.descriptor()]).unwrap_err();
    assert_eq!(
        cyclic_err,
        EditionCoverageError::CyclicHandoff {
            manifest_roots: canonicalize_links([
                c1.descriptor().manifest_root().clone(),
                c2.descriptor().manifest_root().clone(),
            ]),
        }
    );
    assert_eq!(
        cyclic_err.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(cyclic_err.is_covering_rejected());
    assert!(!cyclic_err.is_invalid_shard());
    assert!(!cyclic_err.should_quarantine_shard());
    assert!(!cyclic_err.fault_attribution().should_quarantine_shard());

    // Constituent valid shard C2 remains eligible for reuse in an acyclic covering of R!
    let s_r_a_top = build_draft_shard(
        &[(&cid_r, &raw_r), (&cid_a, &raw_a)],
        [cid_r.clone()],
        [cid_b.clone(), cid_c.clone()],
    );
    let s_d_only = build_draft_shard(&[(&cid_d, &raw_d), (&cid_f, &raw_f)], [cid_d.clone()], []);
    let reused_cov = verify_edition_coverage(
        &cid_r,
        [
            s_r_a_top.descriptor(),
            c2.descriptor(),
            s_d_only.descriptor(),
        ],
    )
    .unwrap();
    assert_eq!(reused_cov.shard_count, 3);
    assert_eq!(reused_cov.topological_order, vec![0, 1, 2]);

    // 7. Diamond shard-handoff covering (S1 -> S2, S1 -> S3, S2 -> S4, S3 -> S4) is valid & acyclic,
    //    and a handoff cycle looping back to R (S1 -> S2 -> S1 via R) is rejected as CyclicHandoff.
    let (cid_d4, raw_d4) = make_plain_object([], b"handoff-diamond-d4");
    let (cid_d2, raw_d2) = make_plain_object([cid_d4.clone()], b"handoff-diamond-d2");
    let (cid_d3, raw_d3) = make_plain_object([cid_d4.clone()], b"handoff-diamond-d3");
    let (cid_d1, raw_d1) =
        make_plain_object([cid_d2.clone(), cid_d3.clone()], b"handoff-diamond-d1");
    let sd1 = build_draft_shard(
        &[(&cid_d1, &raw_d1)],
        [cid_d1.clone()],
        [cid_d2.clone(), cid_d3.clone()],
    );
    let sd2 = build_draft_shard(&[(&cid_d2, &raw_d2)], [cid_d2.clone()], [cid_d4.clone()]);
    let sd3 = build_draft_shard(&[(&cid_d3, &raw_d3)], [cid_d3.clone()], [cid_d4.clone()]);
    let sd4 = build_draft_shard(&[(&cid_d4, &raw_d4)], [cid_d4.clone()], []);
    let cov_diamond = verify_edition_coverage(
        &cid_d1,
        [
            sd1.descriptor(),
            sd2.descriptor(),
            sd3.descriptor(),
            sd4.descriptor(),
        ],
    )
    .unwrap();
    assert_eq!(cov_diamond.shard_count, 4);
    assert_eq!(cov_diamond.topological_order.first(), Some(&0));
    assert_eq!(cov_diamond.topological_order.last(), Some(&3));

    let s_loop_back = build_draft_shard(&[(&cid_d2, &raw_d2)], [cid_d2.clone()], [cid_d1.clone()]);
    let s_loop_start = build_draft_shard(&[(&cid_d1, &raw_d1)], [cid_d1.clone()], [cid_d2.clone()]);
    let loop_back_err = verify_edition_coverage(
        &cid_d1,
        [s_loop_start.descriptor(), s_loop_back.descriptor()],
    )
    .unwrap_err();
    assert!(matches!(
        loop_back_err,
        EditionCoverageError::CyclicHandoff { .. }
    ));
    assert_eq!(
        loop_back_err.fault_attribution(),
        EditionCoverageFault::CoveringRejected
    );
    assert!(!loop_back_err.should_quarantine_shard());

    // 8. Individual invalid descriptor (exceeding active ShardBounds) -> InvalidShard
    //    (ONLY case where EditionCoverageError recommends quarantining that shard!).
    let single_root_only_bounds = ShardBounds {
        max_entry_roots: 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let invalid_desc_err = verify_edition_coverage_with_policy(
        &cid_mr_root,
        [s_top.descriptor(), s_pack.descriptor()],
        &single_root_only_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        invalid_desc_err,
        EditionCoverageError::InvalidDescriptor {
            index: 1,
            ref manifest_root,
            error: ShardError::BoundsExceeded {
                kind: ShardBoundKind::EntryRootCount,
                ..
            },
        } if manifest_root == s_pack.descriptor().manifest_root()
    ));
    assert_eq!(
        invalid_desc_err.fault_attribution(),
        EditionCoverageFault::InvalidShard
    );
    assert!(invalid_desc_err.is_invalid_shard());
    assert!(!invalid_desc_err.is_covering_rejected());
    assert!(invalid_desc_err.should_quarantine_shard());
    assert!(
        invalid_desc_err
            .fault_attribution()
            .should_quarantine_shard()
    );

    // 9. Policy gaps on edition_root or DurableOnly -> PolicyGap (no quarantine).
    let foreign_root = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xCC; 32],
    )
    .unwrap();
    let foreign_root_err =
        verify_edition_coverage(&foreign_root, [single.descriptor()]).unwrap_err();
    assert!(matches!(
        foreign_root_err,
        EditionCoverageError::UnverifiableEditionRoot { .. }
    ));
    assert_eq!(
        foreign_root_err.fault_attribution(),
        EditionCoverageFault::PolicyGap
    );
    assert!(foreign_root_err.is_policy_gap());
    assert!(!foreign_root_err.should_quarantine_shard());

    let durable_err = verify_edition_coverage_with_policy(
        &cid_single_root,
        [single.descriptor()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert!(matches!(
        durable_err,
        EditionCoverageError::UnverifiableEditionRoot {
            error: ShardError::UnsupportedCidVersion { .. },
            ..
        }
    ));
    assert_eq!(
        durable_err.fault_attribution(),
        EditionCoverageFault::PolicyGap
    );
    assert!(!durable_err.should_quarantine_shard());
}

#[test]
fn status_and_fault_classification_local_gaps_corrupt_data_io_and_peer_faults() {
    let (cid_stop, raw_stop) = make_plain_object([], b"stop-boundary-obj");
    let (cid_l1, raw_l1) = make_plain_object([], b"owned-l1");
    let (cid_l2, raw_l2) = make_plain_object([], b"owned-l2");
    let (cid_root, raw_root) = make_plain_object(
        [cid_l1.clone(), cid_l2.clone(), cid_stop.clone()],
        b"owned-root",
    );

    let shard = build_draft_shard(
        &[
            (&cid_root, &raw_root),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
        ],
        [cid_root.clone()],
        [cid_stop.clone()],
    );

    // 1. Corrupt stop_boundary sitting in LocalStore NEVER breaks WholeShard!
    let store = MemoryLocalStore::unlimited();
    store_objects(
        &store,
        &[
            (&cid_root, &raw_root),
            (&cid_l1, &raw_l1),
            (&cid_l2, &raw_l2),
            (&cid_stop, &raw_stop),
        ],
    );
    assert!(store.corrupt_stored_object(&cid_stop));
    let with_corrupt_stop = block_on_ready(verify_shard_structural_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        with_corrupt_stop.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![cid_stop.clone()],
        }
    );

    // 2. Missing owned object (UnavailableLocally) + locally corrupted owned object
    //    (CorruptLocalData): BOTH yield Incomplete with Local fault (NEVER publisher/peer)!
    block_on_ready(store.delete_object(&cid_l1)).unwrap();
    assert!(store.corrupt_stored_object(&cid_l2));

    let inv_gap = block_on_ready(verify_shard_inventory_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        inv_gap.status(),
        &ShardInventoryStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: vec![cid_l1.clone()],
            corrupt_local_objects: vec![cid_l2.clone()],
            unverifiable_objects: Vec::new(),
        }
    );
    assert!(inv_gap.status().has_local_corruption());
    assert_eq!(
        inv_gap.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(
        inv_gap.repair_object_cids(),
        BTreeSet::from([cid_l1.clone(), cid_l2.clone()])
    );

    let struct_gap = block_on_ready(verify_shard_structural_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        struct_gap.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: vec![cid_l1.clone()],
            corrupt_local_objects: vec![cid_l2.clone()],
            unverifiable_objects: Vec::new(),
        }
    );
    assert_eq!(
        struct_gap.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(
        struct_gap.status.repair_object_cids(),
        canonicalize_links([cid_l1.clone(), cid_l2.clone()])
    );

    // Repairing missing L1 + corrupt L2 restores WholeShard cleanly.
    store_objects(&store, &[(&cid_l1, &raw_l1), (&cid_l2, &raw_l2)]);
    assert!(
        block_on_ready(verify_shard_structural_in_store(
            shard.descriptor(),
            shard.manifest().pages(),
            &store,
        ))
        .unwrap()
        .is_structurally_complete()
    );

    // 3. Non-conforming LocalStore returning bad local bytes in Ok(bytes) still classifies
    //    strictly as local corruption (never blaming a remote peer).
    let mut bad_local_bytes = raw_l2.clone();
    bad_local_bytes[0] ^= 0xFF;
    let unchecked_store = UncheckedLocalStore {
        objects: BTreeMap::from([
            (cid_root.clone(), Arc::from(raw_root.as_slice())),
            (cid_l1.clone(), Arc::from(raw_l1.as_slice())),
            (cid_l2.clone(), Arc::from(bad_local_bytes.as_slice())),
        ]),
    };
    let unchecked_report = block_on_ready(verify_shard_inventory_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &unchecked_store,
    ))
    .unwrap();
    assert_eq!(
        unchecked_report.corrupt_local_objects(),
        &BTreeSet::from([cid_l2.clone()])
    );
    assert_eq!(
        unchecked_report.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );

    // 4. LocalStore I/O error -> Err(LocalStore(Io)) with Local fault, no quarantine.
    store.inject_next_io_error("disk read failed");
    let io_err = block_on_ready(verify_shard_structural_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(io_err.fault_attribution(), ShardVerificationFault::Local);
    assert!(io_err.is_local_fault());
    assert!(!io_err.should_quarantine_shard());

    // 5. Pure mode RawObjectLookup with Result<Vec<u8>, LocalStoreError> preserves CorruptLocalData.
    let pure_corrupt_map: BTreeMap<Cid, Result<Vec<u8>, LocalStoreError>> = BTreeMap::from([
        (cid_root.clone(), Ok(raw_root.clone())),
        (cid_l1.clone(), Err(LocalStoreError::UnavailableLocally)),
        (
            cid_l2.clone(),
            Err(LocalStoreError::CorruptLocalData("on-disk bitflip".into())),
        ),
    ]);
    let pure_corrupt_report = verify_shard_structural(
        shard.descriptor(),
        shard.manifest().pages(),
        &pure_corrupt_map,
    )
    .unwrap();
    assert_eq!(pure_corrupt_report.status, struct_gap.status);

    // 6. Peer faults (pure mode): tampered manifest page, tampered object bytes,
    //    oversized manifest page, oversized raw object bytes -> Peer fault (no quarantine).
    let mut tampered_pages = shard.manifest().pages().clone();
    tampered_pages
        .get_mut(shard.descriptor().manifest_root())
        .unwrap()[0] ^= 0x01;
    let peer_manifest_err = verify_shard_inventory(
        shard.descriptor(),
        &tampered_pages,
        &BTreeMap::<Cid, Vec<u8>>::new(),
    )
    .unwrap_err();
    assert!(matches!(
        peer_manifest_err,
        ShardVerificationError::Shard(ShardError::IntegrityMismatch { .. })
    ));
    assert_eq!(
        peer_manifest_err.fault_attribution(),
        ShardVerificationFault::Peer
    );
    assert!(peer_manifest_err.is_peer_fault());
    assert!(!peer_manifest_err.should_quarantine_shard());

    let mut tampered_objects = BTreeMap::from([
        (cid_root.clone(), raw_root.clone()),
        (cid_l1.clone(), raw_l1.clone()),
        (cid_l2.clone(), bad_local_bytes),
    ]);
    let peer_obj_err = verify_shard_inventory(
        shard.descriptor(),
        shard.manifest().pages(),
        &tampered_objects,
    )
    .unwrap_err();
    assert!(matches!(
        peer_obj_err,
        ShardVerificationError::Shard(ShardError::IntegrityMismatch { .. })
    ));
    assert_eq!(
        peer_obj_err.fault_attribution(),
        ShardVerificationFault::Peer
    );
    assert!(!peer_obj_err.should_quarantine_shard());

    // Oversized unverified object bytes exceed max_raw_object_bytes before hashing -> Peer fault.
    tampered_objects.insert(
        cid_l2.clone(),
        vec![0x42; ShardBounds::DRAFT_DEFAULT.max_raw_object_bytes + 1],
    );
    let peer_large_err = verify_shard_inventory(
        shard.descriptor(),
        shard.manifest().pages(),
        &tampered_objects,
    )
    .unwrap_err();
    assert!(matches!(
        peer_large_err,
        ShardVerificationError::Shard(ShardError::RawRecordTooLarge {
            kind: ShardBoundKind::RawObjectBytes,
            ..
        })
    ));
    assert_eq!(
        peer_large_err.fault_attribution(),
        ShardVerificationFault::Peer
    );
    assert!(!peer_large_err.should_quarantine_shard());
}

#[test]
fn unsupported_cids_unfamiliar_envelope_version_and_opaque_payload_codecs() {
    let cid_foreign_hash = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xB2; 48],
    )
    .unwrap();
    let cid_foreign_ver = Cid::from_parts(
        CidVersion::from_u8(0x02),
        HashAlgorithm::from_u8(0x01),
        &[0xC2; 20],
    )
    .unwrap();
    let cid_foreign_stop = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xD2; 32],
    )
    .unwrap();

    // 1. Unsupported manifest_root or entry_root CID in raw descriptor bytes -> immediate
    //    PolicyGap rejection (no quarantine, zero manifest pages fetched).
    let (cid_leaf, raw_leaf) = make_plain_object([], b"simple-leaf");
    let mut bad_manifest_root_bytes = Vec::new();
    bad_manifest_root_bytes.extend_from_slice(SHARD_DOMAIN_MAGIC);
    bad_manifest_root_bytes.push(ShardDescriptorVersion::DRAFT_V1.as_u8());
    bad_manifest_root_bytes.push(0x81); // ShardDescriptor
    bad_manifest_root_bytes.extend_from_slice(cid_foreign_hash.as_canonical_bytes());
    encode_uvarint(1, &mut bad_manifest_root_bytes);
    bad_manifest_root_bytes.extend_from_slice(cid_leaf.as_canonical_bytes());
    encode_uvarint(0, &mut bad_manifest_root_bytes);
    encode_uvarint(1, &mut bad_manifest_root_bytes);
    encode_uvarint(raw_leaf.len() as u64, &mut bad_manifest_root_bytes);
    let bad_manifest_shard_id = ShardId::from_draft_sha256(&bad_manifest_root_bytes);
    let manifest_gap: ShardVerificationError = verify_and_decode_shard_descriptor(
        &bad_manifest_shard_id,
        &bad_manifest_root_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err()
    .into();
    assert_eq!(
        manifest_gap.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(manifest_gap.is_policy_gap());
    assert!(!manifest_gap.should_quarantine_shard());

    let mut bad_entry_root_bytes = Vec::new();
    bad_entry_root_bytes.extend_from_slice(SHARD_DOMAIN_MAGIC);
    bad_entry_root_bytes.push(ShardDescriptorVersion::DRAFT_V1.as_u8());
    bad_entry_root_bytes.push(0x81);
    bad_entry_root_bytes.extend_from_slice(cid_leaf.as_canonical_bytes());
    encode_uvarint(1, &mut bad_entry_root_bytes);
    bad_entry_root_bytes.extend_from_slice(cid_foreign_ver.as_canonical_bytes());
    encode_uvarint(0, &mut bad_entry_root_bytes);
    encode_uvarint(1, &mut bad_entry_root_bytes);
    encode_uvarint(10, &mut bad_entry_root_bytes);
    let bad_entry_shard_id = ShardId::from_draft_sha256(&bad_entry_root_bytes);
    let entry_gap: ShardVerificationError = verify_and_decode_shard_descriptor(
        &bad_entry_shard_id,
        &bad_entry_root_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err()
    .into();
    assert_eq!(
        entry_gap.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!entry_gap.should_quarantine_shard());

    // 2. Non-entry owned foreign CIDs yield Incomplete (unverifiable, PolicyGap) while
    //    siblings still verify and downstream nodes are not falsely blamed on publisher.
    let (cid_supported_sib, raw_supported_sib) = make_plain_object([], b"supported-sib");
    let (cid_behind_foreign, raw_behind_foreign) = make_plain_object([], b"behind-foreign");
    let (cid_root_mixed, raw_root_mixed) = make_plain_object(
        [
            cid_supported_sib.clone(),
            cid_foreign_hash.clone(),
            cid_foreign_ver.clone(),
            cid_foreign_stop.clone(),
        ],
        b"mixed-root",
    );
    let mixed_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [
            ManifestEntry::from_raw_slice(cid_root_mixed.clone(), &raw_root_mixed).unwrap(),
            ManifestEntry::from_raw_slice(cid_supported_sib.clone(), &raw_supported_sib).unwrap(),
            ManifestEntry::from_raw_slice(cid_behind_foreign.clone(), &raw_behind_foreign).unwrap(),
            ManifestEntry::new(cid_foreign_hash.clone(), 42).unwrap(),
            ManifestEntry::new(cid_foreign_ver.clone(), 24).unwrap(),
        ],
        [cid_root_mixed.clone()],
        [cid_foreign_stop.clone()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let store = MemoryLocalStore::unlimited();
    store_objects(
        &store,
        &[
            (&cid_root_mixed, &raw_root_mixed),
            (&cid_supported_sib, &raw_supported_sib),
            (&cid_behind_foreign, &raw_behind_foreign),
        ],
    );

    let inv_unver = block_on_ready(verify_shard_inventory_in_store(
        mixed_shard.descriptor(),
        mixed_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        inv_unver.status(),
        &ShardInventoryStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: Vec::new(),
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: canonicalize_links([
                cid_foreign_hash.clone(),
                cid_foreign_ver.clone(),
            ]),
        }
    );
    assert!(inv_unver.status().has_unverifiable());
    assert_eq!(
        inv_unver.fault_attribution(),
        Some(ShardVerificationFault::PolicyGap)
    );
    assert!(inv_unver.verified_objects().contains(&cid_supported_sib));

    let struct_unver = block_on_ready(verify_shard_structural_in_store(
        mixed_shard.descriptor(),
        mixed_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        struct_unver.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: Vec::new(),
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: canonicalize_links([
                cid_foreign_hash.clone(),
                cid_foreign_ver.clone(),
            ]),
        }
    );
    assert_eq!(
        struct_unver.fault_attribution(),
        Some(ShardVerificationFault::PolicyGap)
    );

    // Foreign CID in stop_boundaries ONLY -> valid WholeShard!
    let (cid_root_foreign_stop, raw_root_foreign_stop) = make_plain_object(
        [cid_supported_sib.clone(), cid_foreign_stop.clone()],
        b"root-foreign-stop",
    );
    let foreign_stop_shard = build_draft_shard(
        &[
            (&cid_root_foreign_stop, &raw_root_foreign_stop),
            (&cid_supported_sib, &raw_supported_sib),
        ],
        [cid_root_foreign_stop.clone()],
        [cid_foreign_stop.clone()],
    );
    store_objects(&store, &[(&cid_root_foreign_stop, &raw_root_foreign_stop)]);
    let foreign_stop_struct = block_on_ready(verify_shard_structural_in_store(
        foreign_stop_shard.descriptor(),
        foreign_stop_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        foreign_stop_struct.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![cid_foreign_stop.clone()],
        }
    );

    // DurableOnly policy rejects draft descriptor immediately as PolicyGap (no quarantine)
    // across both store-read and pure policy entrypoints.
    let durable_err = block_on_ready(verify_shard_inventory_in_store_with_policy(
        foreign_stop_shard.descriptor(),
        foreign_stop_shard.manifest().pages(),
        &store,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    ))
    .unwrap_err();
    assert_eq!(
        durable_err.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!durable_err.should_quarantine_shard());

    let pure_durable_inv_err = verify_shard_inventory_with_policy(
        foreign_stop_shard.descriptor(),
        foreign_stop_shard.manifest().pages(),
        &BTreeMap::<Cid, Vec<u8>>::new(),
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert_eq!(pure_durable_inv_err, durable_err);

    let pure_durable_struct_err = verify_shard_structural_with_policy(
        foreign_stop_shard.descriptor(),
        foreign_stop_shard.manifest().pages(),
        &BTreeMap::<Cid, Vec<u8>>::new(),
        &ShardBounds::DRAFT_DEFAULT,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert_eq!(pure_durable_struct_err, durable_err);

    // 3. Intact owned object with unfamiliar envelope_version (0x02):
    //    - PASSES inventory completeness (bytes match CID + raw_byte_length)!
    //    - Yields structural UnknownChildren { at } (PolicyGap, never assumed empty,
    //      never quarantined, and does not falsely flag behind-node/stop as publisher fault!).
    let raw_v2_obj = vec![0x02, 0x00, 0xDE, 0xAD, 0xBE, 0xEF];
    let cid_v2_obj = Cid::from_draft_sha256(&raw_v2_obj);
    let (cid_behind_v2, raw_behind_v2) = make_plain_object([], b"child-behind-v2");
    let (cid_root_v2, raw_root_v2) = make_plain_object([cid_v2_obj.clone()], b"root-with-v2");
    let v2_shard = build_draft_shard(
        &[
            (&cid_root_v2, &raw_root_v2),
            (&cid_v2_obj, &raw_v2_obj),
            (&cid_behind_v2, &raw_behind_v2),
        ],
        [cid_root_v2.clone()],
        [cid_foreign_stop.clone()],
    );
    store_objects(
        &store,
        &[
            (&cid_root_v2, &raw_root_v2),
            (&cid_v2_obj, &raw_v2_obj),
            (&cid_behind_v2, &raw_behind_v2),
        ],
    );

    let v2_inv = block_on_ready(verify_shard_inventory_in_store(
        v2_shard.descriptor(),
        v2_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(v2_inv.status(), &ShardInventoryStatus::Complete);

    let v2_struct = block_on_ready(verify_shard_structural_in_store(
        v2_shard.descriptor(),
        v2_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        v2_struct.status,
        ShardStructuralStatus::UnknownChildren {
            at: cid_v2_obj.clone(),
        }
    );
    assert_eq!(v2_struct.status.unknown_at(), Some(&cid_v2_obj));
    assert!(!v2_struct.is_structurally_complete());
    assert_eq!(
        v2_struct.fault_attribution(),
        Some(ShardVerificationFault::PolicyGap)
    );
    assert_eq!(
        v2_struct.to_completeness_status(),
        CompletenessStatus::UnknownChildren { at: cid_v2_obj }
    );

    // 4. Intact owned object with unfamiliar payload_codec (0x7F in all 4 codec header bytes)
    //    stays BOTH inventory-complete AND structurally complete!
    let unfamiliar_codec_payload = vec![0x7F, 0x7F, 0x7F, 0x7F, 0x11, 0x22, 0x33, 0x44];
    let (cid_opaque_leaf, raw_opaque_leaf) = make_plain_object([], &unfamiliar_codec_payload);
    let (cid_opaque_root, raw_opaque_root) =
        make_plain_object([cid_opaque_leaf.clone()], &[0x7E, 0x7D, 0x7C, 0x7B, 0x99]);
    let opaque_shard = build_draft_shard(
        &[
            (&cid_opaque_root, &raw_opaque_root),
            (&cid_opaque_leaf, &raw_opaque_leaf),
        ],
        [cid_opaque_root.clone()],
        [],
    );
    store_objects(
        &store,
        &[
            (&cid_opaque_root, &raw_opaque_root),
            (&cid_opaque_leaf, &raw_opaque_leaf),
        ],
    );
    let opaque_struct = block_on_ready(verify_shard_structural_in_store(
        opaque_shard.descriptor(),
        opaque_shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(opaque_struct.status, ShardStructuralStatus::CompleteCopy);
    assert_eq!(opaque_struct.fault_attribution(), None);
}

#[test]
fn all_publisher_faults_quarantine_and_claims_never_assert_durable_retention() {
    let (cid_a, raw_a) = make_plain_object([], b"pub-a");
    let (cid_b, raw_b) = make_plain_object([cid_a.clone()], b"pub-b");
    let (cid_extra, raw_extra) = make_plain_object([], b"pub-unreachable-extra");
    let (cid_dead_stop, _raw_dead_stop) = make_plain_object([], b"pub-dead-stop");

    // 1. Post-CID raw_byte_length mismatch -> Publisher fault (both pure and LocalStore!).
    let wrong_len_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [ManifestEntry::new(cid_a.clone(), raw_a.len() as u64 + 7).unwrap()],
        [cid_a.clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let store = MemoryLocalStore::unlimited();
    store_objects(
        &store,
        &[(&cid_a, &raw_a), (&cid_b, &raw_b), (&cid_extra, &raw_extra)],
    );

    let len_err_store = block_on_ready(verify_shard_inventory_in_store(
        wrong_len_shard.descriptor(),
        wrong_len_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert!(matches!(
        len_err_store,
        ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch { .. })
    ));
    assert_eq!(
        len_err_store.fault_attribution(),
        ShardVerificationFault::Publisher
    );
    assert!(len_err_store.should_quarantine_shard());

    let pure_a = BTreeMap::from([(cid_a.clone(), raw_a.clone())]);
    let len_err_pure = verify_shard_inventory(
        wrong_len_shard.descriptor(),
        wrong_len_shard.manifest().pages(),
        &pure_a,
    )
    .unwrap_err();
    assert_eq!(len_err_pure, len_err_store);

    // 2. Omitted non-boundary child (including foreign child CID) -> OmittedChild (Publisher).
    let foreign_child = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xEE; 32],
    )
    .unwrap();
    let (cid_parent_foreign, raw_parent_foreign) =
        make_plain_object([foreign_child.clone()], b"parent-with-omitted-foreign");
    let omit_foreign_shard = build_draft_shard(
        &[(&cid_parent_foreign, &raw_parent_foreign)],
        [cid_parent_foreign.clone()],
        [],
    );
    store_objects(&store, &[(&cid_parent_foreign, &raw_parent_foreign)]);
    let omit_err = block_on_ready(verify_shard_structural_in_store(
        omit_foreign_shard.descriptor(),
        omit_foreign_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(
        omit_err,
        ShardVerificationError::OmittedChild {
            parent: cid_parent_foreign,
            child: foreign_child,
        }
    );
    assert!(omit_err.should_quarantine_shard());

    // 3. Unreachable manifest member (unlinked extra object in M(S)) -> UnreachableManifestMembers.
    let unreach_shard = build_draft_shard(
        &[(&cid_b, &raw_b), (&cid_a, &raw_a), (&cid_extra, &raw_extra)],
        [cid_b.clone()],
        [],
    );
    let unreach_err = block_on_ready(verify_shard_structural_in_store(
        unreach_shard.descriptor(),
        unreach_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(
        unreach_err,
        ShardVerificationError::UnreachableManifestMembers {
            unreachable: vec![cid_extra],
        }
    );
    assert!(unreach_err.should_quarantine_shard());

    // 3b. Multi-root shard with internal shared diamond (Ra -> D, Rb -> D):
    //     valid when entry_roots = [Ra, Rb], rejected as UnreachableManifestMembers if Rb omitted!
    let (cid_shared_d, raw_shared_d) = make_plain_object([], b"mr-internal-diamond-d");
    let (cid_ra, raw_ra) = make_plain_object([cid_shared_d.clone()], b"mr-internal-diamond-ra");
    let (cid_rb, raw_rb) = make_plain_object([cid_shared_d.clone()], b"mr-internal-diamond-rb");
    let mr_diamond_valid = build_draft_shard(
        &[
            (&cid_ra, &raw_ra),
            (&cid_rb, &raw_rb),
            (&cid_shared_d, &raw_shared_d),
        ],
        [cid_ra.clone(), cid_rb.clone()],
        [],
    );
    let mr_diamond_omitted_root = build_draft_shard(
        &[
            (&cid_ra, &raw_ra),
            (&cid_rb, &raw_rb),
            (&cid_shared_d, &raw_shared_d),
        ],
        [cid_ra.clone()],
        [],
    );
    store_objects(
        &store,
        &[
            (&cid_ra, &raw_ra),
            (&cid_rb, &raw_rb),
            (&cid_shared_d, &raw_shared_d),
        ],
    );
    assert_eq!(
        block_on_ready(verify_shard_structural_in_store(
            mr_diamond_valid.descriptor(),
            mr_diamond_valid.manifest().pages(),
            &store,
        ))
        .unwrap()
        .status,
        ShardStructuralStatus::CompleteCopy
    );
    let omitted_root_err = block_on_ready(verify_shard_structural_in_store(
        mr_diamond_omitted_root.descriptor(),
        mr_diamond_omitted_root.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(
        omitted_root_err,
        ShardVerificationError::UnreachableManifestMembers {
            unreachable: vec![cid_rb],
        }
    );
    assert!(omitted_root_err.should_quarantine_shard());

    // 4. Dead stop_boundaries -> DeadStopBoundaries (Publisher).
    let dead_stop_shard = build_draft_shard(
        &[(&cid_b, &raw_b), (&cid_a, &raw_a)],
        [cid_b.clone()],
        [cid_dead_stop.clone()],
    );
    let dead_err = block_on_ready(verify_shard_structural_in_store(
        dead_stop_shard.descriptor(),
        dead_stop_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(
        dead_err,
        ShardVerificationError::DeadStopBoundaries {
            dead: vec![cid_dead_stop],
        }
    );
    assert!(dead_err.should_quarantine_shard());

    // 5. Redundant entry_roots (B -> A, both B and A declared as entry_roots) -> RedundantEntryRoot.
    let redundant_root_shard = build_draft_shard(
        &[(&cid_b, &raw_b), (&cid_a, &raw_a)],
        [cid_b.clone(), cid_a.clone()],
        [],
    );
    let redundant_err = block_on_ready(verify_shard_structural_in_store(
        redundant_root_shard.descriptor(),
        redundant_root_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert_eq!(
        redundant_err,
        ShardVerificationError::RedundantEntryRoot {
            cid: cid_a.clone(),
            incoming_from: cid_b.clone(),
        }
    );
    assert!(redundant_err.should_quarantine_shard());

    // 6. Malformed ObjectEnvelope on CID-verified bytes (unsorted links) -> passes inventory,
    //    rejected by structural with MalformedObjectEnvelope (Publisher).
    let (lo, hi) = if cid_a < cid_b {
        (cid_a.clone(), cid_b.clone())
    } else {
        (cid_b.clone(), cid_a.clone())
    };
    let mut raw_unsorted_env = vec![EnvelopeVersion::DRAFT_V1.as_u8(), 0x02];
    raw_unsorted_env.extend_from_slice(hi.as_canonical_bytes());
    raw_unsorted_env.extend_from_slice(lo.as_canonical_bytes());
    raw_unsorted_env.extend_from_slice(b"opaque");
    let cid_unsorted = Cid::from_draft_sha256(&raw_unsorted_env);
    let malformed_shard = build_draft_shard(
        &[
            (&cid_unsorted, &raw_unsorted_env),
            (&cid_a, &raw_a),
            (&cid_b, &raw_b),
        ],
        [cid_unsorted.clone()],
        [],
    );
    store_objects(&store, &[(&cid_unsorted, &raw_unsorted_env)]);
    assert_eq!(
        block_on_ready(verify_shard_inventory_in_store(
            malformed_shard.descriptor(),
            malformed_shard.manifest().pages(),
            &store,
        ))
        .unwrap()
        .status(),
        &ShardInventoryStatus::Complete
    );
    let malformed_err = block_on_ready(verify_shard_structural_in_store(
        malformed_shard.descriptor(),
        malformed_shard.manifest().pages(),
        &store,
    ))
    .unwrap_err();
    assert!(matches!(
        malformed_err,
        ShardVerificationError::MalformedObjectEnvelope {
            ref object_cid,
            error: ObjectError::UnsortedOrDuplicateLinks { .. },
        } if *object_cid == cid_unsorted
    ));
    assert!(malformed_err.should_quarantine_shard());

    // Custom tight ObjectBounds (max_links = 0) rejects valid 1-link object B as Publisher fault.
    let valid_ab_shard =
        build_draft_shard(&[(&cid_b, &raw_b), (&cid_a, &raw_a)], [cid_b.clone()], []);
    let tight_obj_bounds = ObjectBounds {
        max_links: 0,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let bounds_err = block_on_ready(verify_shard_structural_in_store_with_policy(
        valid_ab_shard.descriptor(),
        valid_ab_shard.manifest().pages(),
        &store,
        &ShardBounds::DRAFT_DEFAULT,
        &tight_obj_bounds,
        FormatPolicy::AllowDraft,
    ))
    .unwrap_err();
    assert!(matches!(
        bounds_err,
        ShardVerificationError::MalformedObjectEnvelope {
            ref object_cid,
            error: ObjectError::BoundsExceeded { .. },
        } if *object_cid == cid_b
    ));
    assert!(bounds_err.should_quarantine_shard());

    // Inventory Peer fault takes strict precedence over structural MalformedObjectEnvelope.
    let mut bad_a = raw_a.clone();
    bad_a[0] ^= 0x01;
    let precedence_map = BTreeMap::from([
        (cid_unsorted.clone(), raw_unsorted_env.clone()),
        (cid_a.clone(), bad_a),
        (cid_b.clone(), raw_b.clone()),
    ]);
    let prec_err = verify_shard_structural(
        malformed_shard.descriptor(),
        malformed_shard.manifest().pages(),
        &precedence_map,
    )
    .unwrap_err();
    assert_eq!(prec_err.fault_attribution(), ShardVerificationFault::Peer);

    // 7. Synthetic internal cycles via verify_shard_link_graph (defense in depth):
    //    self-loop, cycle through entry_root, reachable cycle, and detached cycle —
    //    all requiring a genuine descriptor-bound ShardInventoryReport with raw
    //    lengths large enough to house a 1-link envelope under validate_with_encoded_len!
    let (cid_cyc_a, raw_cyc_a) = make_plain_object([], &[b'a'; 64]);
    let (cid_cyc_b, raw_cyc_b) = make_plain_object([cid_cyc_a.clone()], &[b'b'; 64]);
    let cyc_ab_shard = build_draft_shard(
        &[(&cid_cyc_b, &raw_cyc_b), (&cid_cyc_a, &raw_cyc_a)],
        [cid_cyc_b.clone()],
        [],
    );
    let cyc_ab_raw_map = BTreeMap::from([
        (cid_cyc_a.clone(), raw_cyc_a.clone()),
        (cid_cyc_b.clone(), raw_cyc_b.clone()),
    ]);
    let inv_ab = verify_shard_inventory(
        cyc_ab_shard.descriptor(),
        cyc_ab_shard.manifest().pages(),
        &cyc_ab_raw_map,
    )
    .unwrap();
    assert!(inv_ab.is_complete());

    // 7a. Two-node cycle involving entry_root: B -> A -> B.
    let env_cycle_root = BTreeMap::from([
        (
            cid_cyc_b.clone(),
            ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cid_cyc_a.clone()], vec![])
                .unwrap(),
        ),
        (
            cid_cyc_a.clone(),
            ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cid_cyc_b.clone()], vec![])
                .unwrap(),
        ),
    ]);
    let cyc_root_err =
        verify_shard_link_graph(cyc_ab_shard.descriptor(), &inv_ab, &env_cycle_root).unwrap_err();
    assert_eq!(
        cyc_root_err,
        ShardVerificationError::InternalCycle {
            cycle_members: canonicalize_links([cid_cyc_a.clone(), cid_cyc_b.clone()]),
        }
    );
    assert!(cyc_root_err.should_quarantine_shard());

    // 7b. Self-loop: A -> A.
    let single_a = build_draft_shard(&[(&cid_cyc_a, &raw_cyc_a)], [cid_cyc_a.clone()], []);
    let pure_cyc_a = BTreeMap::from([(cid_cyc_a.clone(), raw_cyc_a.clone())]);
    let inv_a = verify_shard_inventory(
        single_a.descriptor(),
        single_a.manifest().pages(),
        &pure_cyc_a,
    )
    .unwrap();
    assert!(inv_a.is_complete());
    let env_self_loop = BTreeMap::from([(
        cid_cyc_a.clone(),
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cid_cyc_a.clone()], vec![]).unwrap(),
    )]);
    let self_loop_err =
        verify_shard_link_graph(single_a.descriptor(), &inv_a, &env_self_loop).unwrap_err();
    assert_eq!(
        self_loop_err,
        ShardVerificationError::InternalCycle {
            cycle_members: vec![cid_cyc_a.clone()],
        }
    );

    // 7c. Detached cycle inside M(S): R -> [], A -> B -> A.
    let (cid_r0, raw_r0) = make_plain_object([], b"detached-cycle-root");
    let three_shard = build_draft_shard(
        &[
            (&cid_r0, &raw_r0),
            (&cid_cyc_a, &raw_cyc_a),
            (&cid_cyc_b, &raw_cyc_b),
        ],
        [cid_r0.clone()],
        [],
    );
    let three_raw_map = BTreeMap::from([
        (cid_r0.clone(), raw_r0.clone()),
        (cid_cyc_a.clone(), raw_cyc_a.clone()),
        (cid_cyc_b.clone(), raw_cyc_b.clone()),
    ]);
    let inv_three = verify_shard_inventory(
        three_shard.descriptor(),
        three_shard.manifest().pages(),
        &three_raw_map,
    )
    .unwrap();
    assert!(inv_three.is_complete());
    let env_detached_cycle = BTreeMap::from([
        (
            cid_r0.clone(),
            ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![], vec![]).unwrap(),
        ),
        (
            cid_cyc_a.clone(),
            ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cid_cyc_b.clone()], vec![])
                .unwrap(),
        ),
        (
            cid_cyc_b.clone(),
            ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cid_cyc_a.clone()], vec![])
                .unwrap(),
        ),
    ]);
    let detached_err =
        verify_shard_link_graph(three_shard.descriptor(), &inv_three, &env_detached_cycle)
            .unwrap_err();
    assert_eq!(
        detached_err,
        ShardVerificationError::InternalCycle {
            cycle_members: canonicalize_links([cid_cyc_a, cid_cyc_b]),
        }
    );
    assert!(detached_err.should_quarantine_shard());

    // 8. None of Claims 1-3 (inventory, structural, edition coverage) claims durable retention
    //    across LocalStore::flush()!
    let volatile_store = MemoryLocalStore::unlimited();
    store_objects(&volatile_store, &[(&cid_b, &raw_b), (&cid_a, &raw_a)]);
    assert!(volatile_store.usage_snapshot().has_unflushed_changes);
    assert_eq!(volatile_store.usage_snapshot().durable_bytes(), 0);
    assert!(!block_on_ready(volatile_store.is_object_durable(&cid_b)).unwrap());
    assert!(!block_on_ready(volatile_store.is_object_durable(&cid_a)).unwrap());

    assert!(
        block_on_ready(verify_shard_inventory_in_store(
            valid_ab_shard.descriptor(),
            valid_ab_shard.manifest().pages(),
            &volatile_store,
        ))
        .unwrap()
        .is_complete()
    );
    assert!(
        block_on_ready(verify_shard_structural_in_store(
            valid_ab_shard.descriptor(),
            valid_ab_shard.manifest().pages(),
            &volatile_store,
        ))
        .unwrap()
        .is_structurally_complete()
    );
    assert!(verify_edition_coverage(&cid_b, [valid_ab_shard.descriptor()]).is_ok());
    // Crash before flush loses volatile objects — proving claims 1-3 never certified durability.
    volatile_store.simulate_crash();
    assert!(
        block_on_ready(verify_shard_inventory_in_store(
            valid_ab_shard.descriptor(),
            valid_ab_shard.manifest().pages(),
            &volatile_store,
        ))
        .unwrap()
        .status()
        .is_incomplete()
    );
}

#[test]
fn verify_shard_link_graph_requires_descriptor_bound_verified_inventory() {
    // 1. CID-valid wrong-length entry cannot produce CompleteCopy or claim wrong verified_bytes.
    let (cid_a, raw_a) = make_plain_object([], b"wrong-len-object");
    let wrong_len = raw_a.len() as u64 + 7;
    let wrong_len_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [ManifestEntry::new(cid_a.clone(), wrong_len).unwrap()],
        [cid_a.clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    // Passing genuine bytes fails inventory verification immediately as Publisher fault.
    let raw_a_map = BTreeMap::from([(cid_a.clone(), raw_a.clone())]);
    let inv_err = verify_shard_inventory(
        wrong_len_shard.descriptor(),
        wrong_len_shard.manifest().pages(),
        &raw_a_map,
    )
    .unwrap_err();
    assert!(matches!(
        inv_err,
        ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch {
            expected,
            actual,
            ..
        }) if expected == wrong_len && actual == raw_a.len() as u64
    ));
    assert!(inv_err.should_quarantine_shard());

    // Even if an Incomplete inventory (object absent) is paired with the genuine decoded
    // envelope, verify_shard_link_graph MUST NOT upgrade it to CompleteCopy or count wrong_len!
    let empty_objs = BTreeMap::<Cid, Vec<u8>>::new();
    let incomplete_inv = verify_shard_inventory(
        wrong_len_shard.descriptor(),
        wrong_len_shard.manifest().pages(),
        &empty_objs,
    )
    .unwrap();
    assert!(incomplete_inv.status().is_incomplete());
    assert_eq!(incomplete_inv.verified_bytes(), 0);

    let env_a = decode_envelope(
        &raw_a,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let env_a_map = BTreeMap::from([(cid_a.clone(), env_a)]);
    let link_report =
        verify_shard_link_graph(wrong_len_shard.descriptor(), &incomplete_inv, &env_a_map).unwrap();
    assert_eq!(
        link_report.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: vec![cid_a.clone()],
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: Vec::new(),
        }
    );
    assert!(!link_report.is_structurally_complete());
    assert_eq!(link_report.inventory.verified_bytes(), 0);
    assert!(link_report.inventory.verified_objects().is_empty());

    // 2. Inventory from a different descriptor with identical total_objects, total_bytes,
    //    entry_roots, and stop_boundaries (different manifest_root) MUST be rejected!
    let (cid_l1, raw_l1) = make_plain_object([], b"same-size-leaf-1");
    let (cid_l2, raw_l2) = make_plain_object([], b"same-size-leaf-2");
    assert_eq!(raw_l1.len(), raw_l2.len());
    let (cid_root, raw_root) = make_plain_object([cid_l1.clone()], b"shared-entry-root");

    let shard_1 = build_draft_shard(
        &[(&cid_root, &raw_root), (&cid_l1, &raw_l1)],
        [cid_root.clone()],
        [],
    );
    let shard_2 = build_draft_shard(
        &[(&cid_root, &raw_root), (&cid_l2, &raw_l2)],
        [cid_root.clone()],
        [],
    );
    assert_eq!(
        shard_1.descriptor().total_objects(),
        shard_2.descriptor().total_objects()
    );
    assert_eq!(
        shard_1.descriptor().total_bytes(),
        shard_2.descriptor().total_bytes()
    );
    assert_eq!(
        shard_1.descriptor().entry_roots(),
        shard_2.descriptor().entry_roots()
    );
    assert_eq!(
        shard_1.descriptor().stop_boundaries(),
        shard_2.descriptor().stop_boundaries()
    );
    assert_ne!(
        shard_1.descriptor().manifest_root(),
        shard_2.descriptor().manifest_root()
    );

    let objs_1 = BTreeMap::from([
        (cid_root.clone(), raw_root.clone()),
        (cid_l1.clone(), raw_l1.clone()),
    ]);
    let inv_1 =
        verify_shard_inventory(shard_1.descriptor(), shard_1.manifest().pages(), &objs_1).unwrap();
    assert!(inv_1.is_complete());
    assert_eq!(inv_1.descriptor(), shard_1.descriptor());

    let envs_1: BTreeMap<Cid, ObjectEnvelope> = objs_1
        .iter()
        .map(|(cid, raw)| {
            (
                cid.clone(),
                decode_envelope(raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft)
                    .unwrap(),
            )
        })
        .collect();

    // Substituting inv_1 when auditing shard_2 rejects with InventoryDescriptorMismatch (Local).
    let mismatch_err = verify_shard_link_graph(shard_2.descriptor(), &inv_1, &envs_1).unwrap_err();
    assert!(matches!(
        mismatch_err,
        ShardVerificationError::InventoryDescriptorMismatch {
            ref expected,
            ref actual,
        } if expected.as_ref() == shard_2.descriptor() && actual.as_ref() == shard_1.descriptor()
    ));
    assert_eq!(
        mismatch_err.fault_attribution(),
        ShardVerificationFault::Local
    );
    assert!(!mismatch_err.should_quarantine_shard());

    // Passing the matching descriptor + inventory succeeds cleanly.
    let valid_link = verify_shard_link_graph(shard_1.descriptor(), &inv_1, &envs_1).unwrap();
    assert_eq!(valid_link.status, ShardStructuralStatus::CompleteCopy);
    assert_eq!(
        valid_link.inventory.verified_bytes(),
        shard_1.descriptor().total_bytes()
    );
}

#[test]
fn unreached_unknown_envelope_behind_missing_or_corrupt_node_preserves_incomplete() {
    let raw_v2 = vec![0x02, 0x00, 0xCA, 0xFE, 0xBA, 0xBE];
    let cid_v2 = Cid::from_draft_sha256(&raw_v2);
    let (cid_root, raw_root) = make_plain_object([cid_v2.clone()], b"root-above-v2");

    let shard = build_draft_shard(
        &[(&cid_root, &raw_root), (&cid_v2, &raw_v2)],
        [cid_root.clone()],
        [],
    );

    // 1. Entry root missing locally, unknown-version descendant V2 intact locally:
    //    MUST report Incomplete (Local) with [cid_root] in repair_object_cids(), matching
    //    single-root inspect_link_graph_with_policy while retaining V2 in unknown_children!
    let store = MemoryLocalStore::unlimited();
    store_objects(&store, &[(&cid_v2, &raw_v2)]);

    let store_report = block_on_ready(verify_shard_structural_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        store_report.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: vec![cid_root.clone()],
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: Vec::new(),
        }
    );
    assert_eq!(
        store_report.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(
        store_report.status.repair_object_cids(),
        vec![cid_root.clone()]
    );
    assert!(store_report.reachable_present.is_empty());
    assert!(store_report.reachable_unknown_children.is_empty());
    assert_eq!(
        store_report.unknown_children,
        BTreeSet::from([cid_v2.clone()])
    );

    // Pure path matches store-read path identically.
    let pure_map = BTreeMap::from([(cid_v2.clone(), raw_v2.clone())]);
    let pure_report =
        verify_shard_structural(shard.descriptor(), shard.manifest().pages(), &pure_map).unwrap();
    assert_eq!(pure_report.status, store_report.status);
    assert_eq!(
        pure_report.reachable_unknown_children,
        store_report.reachable_unknown_children
    );
    assert_eq!(pure_report.unknown_children, store_report.unknown_children);

    // Exact equivalence with single-root inspect_link_graph_with_policy!
    let env_lookup: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::from([(
        cid_v2.clone(),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x02),
        }),
    )]);
    let single_root = inspect_link_graph_with_policy(
        &cid_root,
        None,
        &env_lookup,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(store_report.to_completeness_status(), single_root.status);
    assert_eq!(
        store_report.reachable_present,
        single_root.reachable_present
    );
    assert_eq!(
        store_report.reachable_unknown_children,
        single_root.unknown_children
    );

    // Once entry root is repaired locally, BFS reaches V2 and reports UnknownChildren { at: V2 }.
    store_objects(&store, &[(&cid_root, &raw_root)]);
    let repaired_report = block_on_ready(verify_shard_structural_in_store(
        shard.descriptor(),
        shard.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert_eq!(
        repaired_report.status,
        ShardStructuralStatus::UnknownChildren { at: cid_v2.clone() }
    );
    assert_eq!(
        repaired_report.reachable_unknown_children,
        BTreeSet::from([cid_v2.clone()])
    );
    assert_eq!(
        repaired_report.unknown_children,
        BTreeSet::from([cid_v2.clone()])
    );

    // 2. Intermediate locally corrupt node R -> M -> V2 (M has CorruptLocalData):
    //    BFS stops before V2, preserving Incomplete with M queued for repair!
    let (cid_mid, raw_mid) = make_plain_object([cid_v2.clone()], b"mid-above-v2");
    let (cid_top, raw_top) = make_plain_object([cid_mid.clone()], b"top-above-mid");
    let chain_shard = build_draft_shard(
        &[
            (&cid_top, &raw_top),
            (&cid_mid, &raw_mid),
            (&cid_v2, &raw_v2),
        ],
        [cid_top.clone()],
        [],
    );
    let chain_store = MemoryLocalStore::unlimited();
    store_objects(
        &chain_store,
        &[
            (&cid_top, &raw_top),
            (&cid_mid, &raw_mid),
            (&cid_v2, &raw_v2),
        ],
    );
    assert!(chain_store.corrupt_stored_object(&cid_mid));

    let chain_report = block_on_ready(verify_shard_structural_in_store(
        chain_shard.descriptor(),
        chain_shard.manifest().pages(),
        &chain_store,
    ))
    .unwrap();
    assert_eq!(
        chain_report.status,
        ShardStructuralStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: Vec::new(),
            corrupt_local_objects: vec![cid_mid.clone()],
            unverifiable_objects: Vec::new(),
        }
    );
    assert_eq!(
        chain_report.fault_attribution(),
        Some(ShardVerificationFault::Local)
    );
    assert_eq!(
        chain_report.status.repair_object_cids(),
        vec![cid_mid.clone()]
    );
    assert_eq!(
        chain_report.reachable_present,
        BTreeSet::from([cid_top.clone()])
    );
    assert!(chain_report.reachable_unknown_children.is_empty());
    assert_eq!(
        chain_report.unknown_children,
        BTreeSet::from([cid_v2.clone()])
    );

    // 3. Complete inventory where an unknown-version object V2 is completely unlinked from
    //    entry_roots (R -> []): V2 is provably unreachable regardless of its outgoing links ->
    //    UnreachableManifestMembers (Publisher fault, quarantine)!
    let (cid_solo, raw_solo) = make_plain_object([], b"solo-root-no-links");
    let unlinked_v2_shard = build_draft_shard(
        &[(&cid_solo, &raw_solo), (&cid_v2, &raw_v2)],
        [cid_solo.clone()],
        [],
    );
    let unlinked_objs = BTreeMap::from([(cid_solo, raw_solo), (cid_v2.clone(), raw_v2)]);
    let unlinked_err = verify_shard_structural(
        unlinked_v2_shard.descriptor(),
        unlinked_v2_shard.manifest().pages(),
        &unlinked_objs,
    )
    .unwrap_err();
    assert_eq!(
        unlinked_err,
        ShardVerificationError::UnreachableManifestMembers {
            unreachable: vec![cid_v2],
        }
    );
    assert_eq!(
        unlinked_err.fault_attribution(),
        ShardVerificationFault::Publisher
    );
    assert!(unlinked_err.should_quarantine_shard());
}

#[test]
fn verify_shard_link_graph_enforces_tightened_max_manifest_page_bytes() {
    // 1. Single-leaf shard verified under default bounds, then re-verified with ONLY
    //    max_manifest_page_bytes tightened one byte below the leaf's encoded length.
    let (cid_a, raw_a) = make_plain_object([], b"single-leaf-page-cap");
    let shard = build_draft_shard(&[(&cid_a, &raw_a)], [cid_a.clone()], []);
    let leaf_len = shard
        .manifest()
        .pages()
        .get(shard.descriptor().manifest_root())
        .unwrap()
        .len();
    let objs = BTreeMap::from([(cid_a.clone(), raw_a.clone())]);
    let envs = BTreeMap::from([(
        cid_a.clone(),
        decode_envelope(
            &raw_a,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap(),
    )]);

    let inv = verify_shard_inventory(shard.descriptor(), shard.manifest().pages(), &objs).unwrap();
    assert!(inv.is_complete());
    assert_eq!(inv.max_manifest_page_bytes(), leaf_len);

    // Exact boundary passes on both direct and reused paths.
    let exact_bounds = ShardBounds {
        max_manifest_page_bytes: leaf_len,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let direct_ok = verify_shard_structural_with_policy(
        shard.descriptor(),
        shard.manifest().pages(),
        &objs,
        &exact_bounds,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(direct_ok.status, ShardStructuralStatus::CompleteCopy);

    let reused_ok = verify_shard_link_graph_with_policy(
        shard.descriptor(),
        &inv,
        &envs,
        &exact_bounds,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(reused_ok.status, ShardStructuralStatus::CompleteCopy);

    // Tightening ONLY max_manifest_page_bytes by 1 byte rejects on BOTH direct and reused paths.
    let tight_bounds = ShardBounds {
        max_manifest_page_bytes: leaf_len - 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let direct_err = verify_shard_structural_with_policy(
        shard.descriptor(),
        shard.manifest().pages(),
        &objs,
        &tight_bounds,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        direct_err,
        ShardVerificationError::Shard(ShardError::RawRecordTooLarge {
            kind: ShardBoundKind::ManifestPageBytes,
            actual,
            limit,
        }) if actual == leaf_len && limit == leaf_len - 1
    ));

    let reused_err = verify_shard_link_graph_with_policy(
        shard.descriptor(),
        &inv,
        &envs,
        &tight_bounds,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        reused_err,
        ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual,
            limit,
        }) if actual == leaf_len as u64 && limit == (leaf_len - 1) as u64
    ));

    // 2. Multi-page manifest (depth >= 1): tightening max_manifest_page_bytes 1 byte below
    //    the largest page rejects on both direct and reused paths (including incomplete
    //    manifests whose verified root internal page exceeds the tightened cap).
    let mut leaves = Vec::with_capacity(260);
    for idx in 0u16..260 {
        let payload = format!("multi-page-leaf-{idx:04}");
        leaves.push(make_plain_object([], payload.as_bytes()));
    }
    let leaf_cids: Vec<Cid> = leaves.iter().map(|(cid, _)| cid.clone()).collect();
    let (root_cid, root_raw) = make_plain_object(leaf_cids, b"multi-page-root");

    let mut all_objs: Vec<(&Cid, &Vec<u8>)> = leaves.iter().map(|(cid, raw)| (cid, raw)).collect();
    all_objs.push((&root_cid, &root_raw));
    let multi_shard = build_draft_shard(&all_objs, [root_cid.clone()], []);
    assert!(multi_shard.manifest().depth() >= 1);

    let max_page_len = multi_shard
        .manifest()
        .pages()
        .values()
        .map(Vec::len)
        .max()
        .unwrap();
    let multi_raw_map: BTreeMap<Cid, Vec<u8>> = all_objs
        .iter()
        .map(|(cid, raw)| ((*cid).clone(), (*raw).clone()))
        .collect();
    let multi_env_map: BTreeMap<Cid, ObjectEnvelope> = multi_raw_map
        .iter()
        .map(|(cid, raw)| {
            (
                cid.clone(),
                decode_envelope(raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft)
                    .unwrap(),
            )
        })
        .collect();

    let multi_inv = verify_shard_inventory(
        multi_shard.descriptor(),
        multi_shard.manifest().pages(),
        &multi_raw_map,
    )
    .unwrap();
    assert!(multi_inv.is_complete());
    assert_eq!(multi_inv.max_manifest_page_bytes(), max_page_len);

    let multi_tight_bounds = ShardBounds {
        max_manifest_page_bytes: max_page_len - 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    assert!(
        verify_shard_structural_with_policy(
            multi_shard.descriptor(),
            multi_shard.manifest().pages(),
            &multi_raw_map,
            &multi_tight_bounds,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .is_err()
    );
    let multi_reused_err = verify_shard_link_graph_with_policy(
        multi_shard.descriptor(),
        &multi_inv,
        &multi_env_map,
        &multi_tight_bounds,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        multi_reused_err,
        ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual,
            limit,
        }) if actual == max_page_len as u64 && limit == (max_page_len - 1) as u64
    ));

    // Partial manifest containing only the root internal page also rejects when tightened
    // below the root page's encoded length.
    let root_page_cid = multi_shard.descriptor().manifest_root().clone();
    let root_page_bytes = multi_shard
        .manifest()
        .pages()
        .get(&root_page_cid)
        .unwrap()
        .clone();
    let root_page_len = root_page_bytes.len();
    let partial_pages = BTreeMap::from([(root_page_cid, root_page_bytes)]);
    let partial_inv =
        verify_shard_inventory(multi_shard.descriptor(), &partial_pages, &multi_raw_map).unwrap();
    assert!(partial_inv.status().is_incomplete());
    assert_eq!(partial_inv.max_manifest_page_bytes(), root_page_len);

    let partial_tight = ShardBounds {
        max_manifest_page_bytes: root_page_len - 1,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let partial_err = verify_shard_link_graph_with_policy(
        multi_shard.descriptor(),
        &partial_inv,
        &multi_env_map,
        &partial_tight,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert!(matches!(
        partial_err,
        ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual,
            limit,
        }) if actual == root_page_len as u64 && limit == (root_page_len - 1) as u64
    ));
}

#[test]
fn verify_shard_link_graph_enforces_exact_encoded_len_on_128_link_envelope() {
    // Authentic 128-link object: link_count = 128 occupies a 2-byte LEB128 varint,
    // making actual wire length strictly 1 byte larger than ObjectEnvelope::min_encoded_len().
    let mut stop_cids = Vec::with_capacity(128);
    for idx in 0u16..128 {
        let payload = format!("boundary-leaf-{idx:03}");
        let (cid, _) = make_plain_object([], payload.as_bytes());
        stop_cids.push(cid);
    }
    let canonical_stops = canonicalize_links(stop_cids);
    assert_eq!(canonical_stops.len(), 128);

    let (root_cid, root_raw) = make_plain_object(canonical_stops.clone(), b"128-link-root");
    let root_env = decode_envelope(
        &root_raw,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(root_env.links().len(), 128);
    assert_eq!(
        root_raw.len(),
        root_env.min_encoded_len().unwrap() + 1,
        "128-link varint must exceed min_encoded_len by exactly 1 byte"
    );

    let shard = build_draft_shard(
        &[(&root_cid, &root_raw)],
        [root_cid.clone()],
        canonical_stops.clone(),
    );
    let raw_map = BTreeMap::from([(root_cid.clone(), root_raw.clone())]);
    let env_map = BTreeMap::from([(root_cid.clone(), root_env)]);

    let inv =
        verify_shard_inventory(shard.descriptor(), shard.manifest().pages(), &raw_map).unwrap();
    assert!(inv.is_complete());

    // Cap ObjectBounds.max_raw_object_bytes one byte below actual encoded length while keeping
    // ShardBounds::DRAFT_DEFAULT: both direct and reused verification must reject identically!
    let tight_obj_bounds = ObjectBounds {
        max_raw_object_bytes: root_raw.len() - 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let direct_err = verify_shard_structural_with_policy(
        shard.descriptor(),
        shard.manifest().pages(),
        &raw_map,
        &ShardBounds::DRAFT_DEFAULT,
        &tight_obj_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    let reused_err = verify_shard_link_graph_with_policy(
        shard.descriptor(),
        &inv,
        &env_map,
        &ShardBounds::DRAFT_DEFAULT,
        &tight_obj_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();

    let expected_err = ShardVerificationError::MalformedObjectEnvelope {
        object_cid: root_cid.clone(),
        error: ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: root_raw.len(),
            limit: root_raw.len() - 1,
        },
    };
    assert_eq!(direct_err, expected_err);
    assert_eq!(reused_err, expected_err);
    assert!(direct_err.should_quarantine_shard());
    assert!(reused_err.should_quarantine_shard());

    // At the exact encoded length, both direct and reused verification certify WholeShard.
    let exact_obj_bounds = ObjectBounds {
        max_raw_object_bytes: root_raw.len(),
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let direct_ok = verify_shard_structural_with_policy(
        shard.descriptor(),
        shard.manifest().pages(),
        &raw_map,
        &ShardBounds::DRAFT_DEFAULT,
        &exact_obj_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let reused_ok = verify_shard_link_graph_with_policy(
        shard.descriptor(),
        &inv,
        &env_map,
        &ShardBounds::DRAFT_DEFAULT,
        &exact_obj_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(
        direct_ok.status,
        ShardStructuralStatus::WholeShard {
            boundaries: canonical_stops.clone(),
        }
    );
    assert_eq!(
        reused_ok.status,
        ShardStructuralStatus::WholeShard {
            boundaries: canonical_stops,
        }
    );
}
