use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use collective_object::{
    Cid, CidVersion, CompressionCodec, EnvelopeVersion, FormatPolicy, HashAlgorithm, ManifestEntry,
    ObjectBounds, ObjectEnvelope, ObjectError, ShardBounds, ShardFormat, WriteEncryption,
    build_shard, canonicalize_links, encode_object,
};
use collective_storage::{
    FnEnvelopeLookup, GcPlanError, GcReachabilityBlocker, GcRetention, GcStorePlanError,
    GcSweepPlanner, LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace,
    plan_gc_sweep, plan_gc_sweep_in_store, plan_gc_sweep_in_store_with_policy,
    plan_gc_sweep_with_policy, verify_shard_structural_in_store,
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

fn make_raw_object(links: &[Cid], payload: &[u8]) -> (Cid, Arc<[u8]>, ObjectEnvelope) {
    let sorted_links = canonicalize_links(links.iter().cloned());
    let encoded = encode_object(
        &sorted_links,
        payload,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid draft object");
    let cid = encoded.cid().clone();
    let raw: Arc<[u8]> = Arc::from(encoded.raw_bytes());
    let env = collective_object::verify_and_decode_envelope(
        &cid,
        &raw,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid envelope");
    (cid, raw, env)
}

#[test]
fn list_object_cids_is_deterministic_across_orders_volatile_crash_corruption_and_delegates() {
    let objects: Vec<(Cid, Arc<[u8]>)> = (0u8..12)
        .map(|i| {
            let (cid, raw, _) = make_raw_object(&[], &[b'o', b'b', b'j', i]);
            (cid, raw)
        })
        .collect();
    let mut expected_sorted: Vec<Cid> = objects.iter().map(|(c, _)| c.clone()).collect();
    expected_sorted.sort();
    expected_sorted.dedup();
    assert_eq!(expected_sorted.len(), 12);

    // Forward, reverse, and interleaved insertion orders produce identical canonical Vec<Cid>.
    let store_fwd = MemoryLocalStore::unlimited();
    let store_rev = MemoryLocalStore::unlimited();
    let store_mix = MemoryLocalStore::unlimited();
    for (cid, raw) in &objects {
        block_on_ready(store_fwd.put_object(cid, Arc::clone(raw))).unwrap();
    }
    for (cid, raw) in objects.iter().rev() {
        block_on_ready(store_rev.put_object(cid, Arc::clone(raw))).unwrap();
    }
    for idx in [5, 0, 11, 2, 9, 1, 7, 4, 10, 3, 8, 6] {
        let (cid, raw) = &objects[idx];
        block_on_ready(store_mix.put_object(cid, Arc::clone(raw))).unwrap();
    }

    assert_eq!(
        block_on_ready(store_fwd.list_object_cids()).unwrap(),
        expected_sorted
    );
    assert_eq!(
        block_on_ready(store_rev.list_object_cids()).unwrap(),
        expected_sorted
    );
    assert_eq!(
        block_on_ready(store_mix.list_object_cids()).unwrap(),
        expected_sorted
    );

    // Blanket impls (&S, Box<dyn LocalStore>, Arc<dyn LocalStore>) delegate faithfully.
    let store_ref: &MemoryLocalStore = &store_fwd;
    assert_eq!(
        block_on_ready(store_ref.list_object_cids()).unwrap(),
        expected_sorted
    );
    let boxed: Box<dyn LocalStore> = Box::new(store_rev);
    assert_eq!(
        block_on_ready(boxed.list_object_cids()).unwrap(),
        expected_sorted
    );
    let shared: Arc<dyn LocalStore> = Arc::new(store_mix);
    assert_eq!(
        block_on_ready(shared.list_object_cids()).unwrap(),
        expected_sorted
    );

    // Volatile puts/deletes appear in live view and revert on crash recovery.
    block_on_ready(store_fwd.flush()).unwrap();
    let (extra_cid, extra_raw, _) = make_raw_object(&[], b"volatile-extra");
    let deleted_cid = expected_sorted[0].clone();
    block_on_ready(store_fwd.put_object(&extra_cid, extra_raw)).unwrap();
    block_on_ready(store_fwd.delete_object(&deleted_cid)).unwrap();

    let live_listed = block_on_ready(store_fwd.list_object_cids()).unwrap();
    assert!(live_listed.contains(&extra_cid));
    assert!(!live_listed.contains(&deleted_cid));
    assert!(live_listed.windows(2).all(|w| w[0] < w[1]));

    store_fwd.simulate_crash();
    assert_eq!(
        block_on_ready(store_fwd.list_object_cids()).unwrap(),
        expected_sorted
    );

    // Locally corrupted objects remain visible in enumeration while get_object rejects them.
    let corrupt_cid = expected_sorted[3].clone();
    assert!(store_fwd.corrupt_stored_object(&corrupt_cid));
    assert!(
        block_on_ready(store_fwd.list_object_cids())
            .unwrap()
            .contains(&corrupt_cid)
    );
    assert!(
        block_on_ready(store_fwd.get_object(&corrupt_cid))
            .unwrap_err()
            .is_corrupt_local_data()
    );

    // Injected I/O error surfaces cleanly from list_object_cids.
    store_fwd.inject_next_io_error("list dir I/O fault");
    assert_eq!(
        block_on_ready(store_fwd.list_object_cids()).unwrap_err(),
        LocalStoreError::Io("list dir I/O fault".into())
    );
}

#[test]
fn collection_namespaces_isolate_the_same_key_across_flush_and_crash() {
    let store = MemoryLocalStore::unlimited();
    let namespaces = [
        MetadataNamespace::COLLECTION_POLICIES,
        MetadataNamespace::COLLECTION_HEADS,
        MetadataNamespace::COLLECTION_EQUIVOCATIONS,
        MetadataNamespace::COLLECTION_LOCAL_COMMITS,
        MetadataNamespace::COLLECTION_PETNAMES,
        MetadataNamespace::COLLECTION_HISTORY_PINS,
    ];
    let key = b"collection";
    for (index, namespace) in namespaces.iter().enumerate() {
        let value = Arc::from(index.to_be_bytes());
        block_on_ready(store.put_metadata(namespace, key, value)).unwrap();
    }
    block_on_ready(store.flush()).unwrap();
    for namespace in &namespaces {
        block_on_ready(store.delete_metadata(namespace, key)).unwrap();
    }
    store.simulate_crash();
    for (index, namespace) in namespaces.iter().enumerate() {
        assert!(block_on_ready(store.is_metadata_durable(namespace, key)).unwrap());
        assert_eq!(
            block_on_ready(store.get_metadata(namespace, key))
                .unwrap()
                .as_deref(),
            Some(index.to_be_bytes().as_slice())
        );
    }
}

#[test]
fn overlapping_bounded_retentions_never_hide_each_other_and_handle_absent_stops() {
    // Shared interior node N1 -> X -> Y -> Z (Z absent locally!).
    // R1 -> N1 (retention A stops at X)
    // R2 -> N1 (retention B stops at Z)
    // Shard cut: S1 root R3 -> {N2, L_s1} (stops at N2), S2 root N2 -> {L_s2}
    // Stray orphan O_stray and unowned stopped external E_unowned (R4 -> E_unowned, stops at E_unowned).
    let (z_cid, _, _) = make_raw_object(&[], b"external-absent-z");
    let (y_cid, _, y_env) = make_raw_object(std::slice::from_ref(&z_cid), b"node-y");
    let (x_cid, _, x_env) = make_raw_object(std::slice::from_ref(&y_cid), b"node-x");
    let (n1_cid, _, n1_env) = make_raw_object(std::slice::from_ref(&x_cid), b"shared-interior-n1");
    let (r1_cid, _, r1_env) = make_raw_object(std::slice::from_ref(&n1_cid), b"root-r1");
    let (r2_cid, _, r2_env) = make_raw_object(std::slice::from_ref(&n1_cid), b"root-r2");

    let (l_s1_cid, _, l_s1_env) = make_raw_object(&[], b"leaf-s1");
    let (l_s2_cid, _, l_s2_env) = make_raw_object(&[], b"leaf-s2");
    let (n2_cid, _, n2_env) = make_raw_object(std::slice::from_ref(&l_s2_cid), b"boundary-n2");
    let (r3_cid, _, r3_env) = make_raw_object(&[n2_cid.clone(), l_s1_cid.clone()], b"root-r3");

    let (e_unowned_cid, _, e_unowned_env) = make_raw_object(&[], b"unowned-present-stop");
    let (r4_cid, _, r4_env) =
        make_raw_object(std::slice::from_ref(&e_unowned_cid), b"root-r4-stops-at-e");
    let (o_stray_cid, _, o_stray_env) = make_raw_object(&[], b"stray-orphan");
    let (reserved_cid, _, reserved_env) =
        make_raw_object(std::slice::from_ref(&z_cid), b"reserved-with-absent-child");

    let mut envelopes: BTreeMap<Cid, ObjectEnvelope> = BTreeMap::new();
    for (c, e) in [
        (y_cid.clone(), y_env),
        (x_cid.clone(), x_env),
        (n1_cid.clone(), n1_env),
        (r1_cid.clone(), r1_env),
        (r2_cid.clone(), r2_env),
        (l_s1_cid.clone(), l_s1_env),
        (l_s2_cid.clone(), l_s2_env),
        (n2_cid.clone(), n2_env),
        (r3_cid.clone(), r3_env),
        (e_unowned_cid.clone(), e_unowned_env),
        (r4_cid.clone(), r4_env),
        (o_stray_cid.clone(), o_stray_env),
        (reserved_cid.clone(), reserved_env),
    ] {
        envelopes.insert(c, e);
    }

    // Intentionally unsorted with duplicates to verify deterministic canonical sweep output.
    let stored_cids = vec![
        o_stray_cid.clone(),
        e_unowned_cid.clone(),
        r4_cid.clone(),
        y_cid.clone(),
        x_cid.clone(),
        n1_cid.clone(),
        r2_cid.clone(),
        r1_cid.clone(),
        l_s2_cid.clone(),
        n2_cid.clone(),
        l_s1_cid.clone(),
        r3_cid.clone(),
        reserved_cid.clone(),
        o_stray_cid.clone(),
    ];

    let ret_a = GcRetention::bounded_root(r1_cid.clone(), [x_cid.clone()]);
    let ret_b = GcRetention::bounded_root(r2_cid.clone(), [z_cid.clone()]);
    let ret_s1 = GcRetention::bounded_root(r3_cid.clone(), [n2_cid.clone()]);
    let ret_s2 = GcRetention::root(n2_cid.clone());
    let ret_r4 = GcRetention::bounded_root(r4_cid.clone(), [e_unowned_cid.clone()]);
    let ret_exact = GcRetention::exact_cids([reserved_cid.clone()]);

    let n1_lookups = AtomicUsize::new(0);
    let z_lookups = AtomicUsize::new(0);
    let counting_lookup = FnEnvelopeLookup(|cid: &Cid| {
        if *cid == n1_cid {
            n1_lookups.fetch_add(1, Ordering::Relaxed);
        }
        if *cid == z_cid {
            z_lookups.fetch_add(1, Ordering::Relaxed);
        }
        Ok(envelopes.get(cid).cloned())
    });

    // Order 1: ret_a (stops at X) BEFORE ret_b (does NOT stop at X); ret_s1 BEFORE ret_s2.
    let plan_1 = plan_gc_sweep(
        &stored_cids,
        &BTreeSet::new(),
        &[
            ret_a.clone(),
            ret_b.clone(),
            ret_s1.clone(),
            ret_s2.clone(),
            ret_r4.clone(),
            ret_exact.clone(),
        ],
        &counting_lookup,
    )
    .unwrap();

    // Order 2: reversed retention order must produce identical live/sweep sets!
    let plan_2 = plan_gc_sweep(
        &stored_cids,
        &BTreeSet::new(),
        &[ret_exact, ret_r4, ret_s2, ret_s1, ret_b, ret_a],
        &envelopes,
    )
    .unwrap();

    assert!(plan_1.can_sweep());
    assert!(plan_2.can_sweep());
    assert_eq!(plan_1.live_cids, plan_2.live_cids);
    assert_eq!(plan_1.sweep_cids, plan_2.sweep_cids);
    assert_eq!(plan_1.encountered_stops, plan_2.encountered_stops);

    // Memoization guarantees N1 was looked up strictly once, and absent allowed stop Z was never looked up.
    assert_eq!(n1_lookups.load(Ordering::Relaxed), 1);
    assert_eq!(z_lookups.load(Ordering::Relaxed), 0);

    // X, Y, N2, L_s2, and reserved_cid MUST all be live despite stops on ret_a / ret_s1!
    for must_live in [
        &r1_cid,
        &r2_cid,
        &n1_cid,
        &x_cid,
        &y_cid,
        &r3_cid,
        &l_s1_cid,
        &n2_cid,
        &l_s2_cid,
        &r4_cid,
        &reserved_cid,
    ] {
        assert!(
            plan_1.live_cids.contains(must_live),
            "expected {must_live} live"
        );
    }

    // Both O_stray and unowned stopped object E_unowned are swept in canonical order!
    let mut expected_sweep = vec![o_stray_cid, e_unowned_cid];
    expected_sweep.sort();
    assert_eq!(plan_1.sweep_cids, expected_sweep);
    assert!(plan_1.uncertain_cids.is_empty());
    assert!(plan_1.encountered_stops.contains(&x_cid));
    assert!(plan_1.encountered_stops.contains(&z_cid));
    assert!(plan_1.encountered_stops.contains(&n2_cid));
}

#[test]
fn planner_fails_closed_on_missing_child_unknown_envelope_unverifiable_cid_and_hard_errors() {
    let (missing_child, _, _) = make_raw_object(&[], b"absent-required-child");
    let (good_leaf, _, good_leaf_env) = make_raw_object(&[], b"present-sibling-leaf");
    let (root_missing, _, root_missing_env) = make_raw_object(
        &[missing_child.clone(), good_leaf.clone()],
        b"root-with-missing-child",
    );
    let (orphan_cid, _, orphan_env) = make_raw_object(&[], b"unreferenced-orphan");
    let (pinned_cid, _, pinned_env) = make_raw_object(&[], b"explicitly-pinned-leaf");

    let mut map: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::new();
    map.insert(good_leaf.clone(), Ok(good_leaf_env));
    map.insert(root_missing.clone(), Ok(root_missing_env));
    map.insert(orphan_cid.clone(), Ok(orphan_env));
    map.insert(pinned_cid.clone(), Ok(pinned_env));

    let stored = vec![
        good_leaf.clone(),
        root_missing.clone(),
        orphan_cid.clone(),
        pinned_cid.clone(),
    ];
    let pins = BTreeSet::from([pinned_cid.clone()]);

    // 1. Missing non-stopped required child -> fail closed, sweep_cids empty, orphan is uncertain!
    let plan_missing = plan_gc_sweep(
        &stored,
        &pins,
        &[GcRetention::root(root_missing.clone())],
        &map,
    )
    .unwrap();
    assert!(!plan_missing.can_sweep());
    assert_eq!(
        plan_missing.first_blocker,
        Some(GcReachabilityBlocker::UnavailableObject {
            at: missing_child.clone()
        })
    );
    assert!(plan_missing.sweep_cids.is_empty());
    assert_eq!(plan_missing.uncertain_cids, vec![orphan_cid.clone()]);
    assert!(plan_missing.live_cids.contains(&good_leaf));
    assert!(plan_missing.live_cids.contains(&pinned_cid));

    // 2. UnknownEnvelopeVersion on retained node -> fail closed, sweep_cids empty!
    let unknown_cid = Cid::from_draft_sha256(b"future-envelope-object");
    let (root_unk, _, root_unk_env) =
        make_raw_object(std::slice::from_ref(&unknown_cid), b"root-u");
    map.insert(
        unknown_cid.clone(),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x82),
        }),
    );
    map.insert(root_unk.clone(), Ok(root_unk_env));

    let stored_with_unk = vec![
        orphan_cid.clone(),
        pinned_cid.clone(),
        unknown_cid.clone(),
        root_unk.clone(),
    ];
    let plan_unk = plan_gc_sweep(
        &stored_with_unk,
        &pins,
        &[GcRetention::root(root_unk)],
        &map,
    )
    .unwrap();
    assert!(!plan_unk.can_sweep());
    assert_eq!(
        plan_unk.first_blocker,
        Some(GcReachabilityBlocker::UnknownChildren {
            at: unknown_cid.clone(),
            version: EnvelopeVersion::from_u8(0x82),
        })
    );
    assert!(plan_unk.sweep_cids.is_empty());
    assert_eq!(plan_unk.uncertain_cids, vec![orphan_cid.clone()]);

    // Unreferenced unknown-envelope object does NOT block sweeping when no retained root reaches it!
    let plan_unreached_unk = plan_gc_sweep(
        &[orphan_cid.clone(), unknown_cid.clone()],
        &BTreeSet::new(),
        &[],
        &map,
    )
    .unwrap();
    assert!(plan_unreached_unk.can_sweep());
    let mut expected_two = vec![orphan_cid.clone(), unknown_cid];
    expected_two.sort();
    assert_eq!(plan_unreached_unk.sweep_cids, expected_two);

    // 3. Unverifiable CID under DurableOnly policy fails closed!
    let plan_durable_only = plan_gc_sweep_with_policy(
        &[pinned_cid.clone(), orphan_cid.clone()],
        &pins,
        &[],
        &map,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap();
    assert!(!plan_durable_only.can_sweep());
    assert!(matches!(
        plan_durable_only.first_blocker,
        Some(GcReachabilityBlocker::UnverifiableCid {
            at,
            source: ObjectError::UnsupportedCidVersion { .. }
        }) if at == pinned_cid
    ));
    assert!(plan_durable_only.sweep_cids.is_empty());

    // Unsupported hash algorithm on retained child also fails closed under AllowDraft.
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x7F),
        &[0xBB; 32],
    )
    .unwrap();
    let (root_foreign, _, root_foreign_env) =
        make_raw_object(std::slice::from_ref(&foreign_cid), b"root-foreign");
    map.insert(root_foreign.clone(), Ok(root_foreign_env));
    let plan_foreign = plan_gc_sweep(
        &[root_foreign.clone(), orphan_cid.clone()],
        &BTreeSet::new(),
        &[GcRetention::root(root_foreign)],
        &map,
    )
    .unwrap();
    assert!(!plan_foreign.can_sweep());
    assert!(matches!(
        plan_foreign.first_blocker,
        Some(GcReachabilityBlocker::UnverifiableCid {
            at,
            source: ObjectError::UnsupportedHashAlgorithm { .. }
        }) if at == foreign_cid
    ));
    assert!(plan_foreign.sweep_cids.is_empty());

    // 4. Hard canonical / integrity error returns Err(GcPlanError).
    let bad_cid = Cid::from_draft_sha256(b"malformed-retained");
    map.insert(
        bad_cid.clone(),
        Err(ObjectError::MalformedEncoding {
            detail: "corrupt envelope",
        }),
    );
    let hard_err = plan_gc_sweep(
        &[bad_cid.clone(), orphan_cid.clone()],
        &BTreeSet::new(),
        &[GcRetention::root(bad_cid.clone())],
        &map,
    )
    .unwrap_err();
    assert_eq!(
        hard_err,
        GcPlanError {
            at: bad_cid,
            error: ObjectError::MalformedEncoding {
                detail: "corrupt envelope",
            },
        }
    );

    // 5. Synthetic cycle terminates deterministically in bounded iterations.
    let cyc_a = Cid::from_draft_sha256(b"cycle-a");
    let cyc_b = Cid::from_draft_sha256(b"cycle-b");
    let env_a =
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cyc_b.clone()], vec![1]).unwrap();
    let env_b =
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![cyc_a.clone()], vec![2]).unwrap();
    map.insert(cyc_a.clone(), Ok(env_a));
    map.insert(cyc_b.clone(), Ok(env_b));
    let plan_cyc = plan_gc_sweep(
        &[cyc_a.clone(), cyc_b.clone(), orphan_cid.clone()],
        &BTreeSet::new(),
        &[GcRetention::root(cyc_a.clone())],
        &map,
    )
    .unwrap();
    assert!(plan_cyc.can_sweep());
    assert!(plan_cyc.live_cids.contains(&cyc_a));
    assert!(plan_cyc.live_cids.contains(&cyc_b));
    assert_eq!(plan_cyc.sweep_cids, vec![orphan_cid]);
}

#[test]
fn plan_gc_sweep_in_store_integrates_verified_shards_and_propagates_store_faults() {
    let store = MemoryLocalStore::unlimited();

    // Build ADR 0014 partial shard S1: R1 -> {N1, N2 (stop)}, N1 -> {L1, D}.
    // N2 is absent locally! Also store an unrelated stray orphan.
    let (l1_cid, l1_raw, _) = make_raw_object(&[], b"shard-leaf-l1");
    let (d_cid, d_raw, _) = make_raw_object(&[], b"shard-diamond-d");
    let (n2_stop_cid, _, _) = make_raw_object(&[], b"external-shard-n2");
    let (n1_cid, n1_raw, _) = make_raw_object(&[l1_cid.clone(), d_cid.clone()], b"shard-n1");
    let (r1_cid, r1_raw, _) = make_raw_object(&[n1_cid.clone(), n2_stop_cid.clone()], b"shard-r1");
    let (stray_cid, stray_raw, _) = make_raw_object(&[], b"stray-unowned-object");

    let s1_objects = [
        (l1_cid.clone(), l1_raw.clone()),
        (d_cid.clone(), d_raw.clone()),
        (n1_cid.clone(), n1_raw.clone()),
        (r1_cid.clone(), r1_raw.clone()),
    ];
    for (cid, raw) in &s1_objects {
        block_on_ready(store.put_object(cid, Arc::clone(raw))).unwrap();
    }
    block_on_ready(store.put_object(&stray_cid, stray_raw)).unwrap();
    block_on_ready(store.flush()).unwrap();

    let built = build_shard(
        ShardFormat::DRAFT_V1,
        s1_objects
            .iter()
            .map(|(c, r)| ManifestEntry::new(c.clone(), r.len() as u64).unwrap()),
        vec![r1_cid.clone()],
        vec![n2_stop_cid.clone()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let structural = block_on_ready(verify_shard_structural_in_store(
        built.descriptor(),
        built.manifest().pages(),
        &store,
    ))
    .unwrap();
    assert!(structural.is_structurally_complete());

    // Both ShardDescriptor (bounded graph cut) and verified ShardStructuralReport (exact M(S))
    // protect exact owned objects without fetching absent N2 and find stray_cid.
    let plan_desc = block_on_ready(plan_gc_sweep_in_store(
        &store,
        &BTreeSet::new(),
        &[GcRetention::from_shard_descriptor(built.descriptor())],
    ))
    .unwrap();
    let plan_struct = block_on_ready(plan_gc_sweep_in_store(
        &store,
        &BTreeSet::new(),
        &[GcRetention::from_shard_structural(&structural)],
    ))
    .unwrap();
    let plan_manifest = block_on_ready(plan_gc_sweep_in_store(
        &store,
        &BTreeSet::new(),
        &[GcRetention::from_verified_manifest(
            structural.inventory.manifest().unwrap(),
        )],
    ))
    .unwrap();

    assert!(plan_desc.can_sweep());
    assert_eq!(plan_desc.sweep_cids, vec![stray_cid.clone()]);
    assert_eq!(plan_struct.sweep_cids, vec![stray_cid.clone()]);
    assert_eq!(plan_manifest.sweep_cids, vec![stray_cid]);
    assert_eq!(plan_desc.live_cids, plan_struct.live_cids);
    assert_eq!(plan_desc.encountered_stops, BTreeSet::from([n2_stop_cid]));

    // Local bit-rot on a retained object returns Err(GcStorePlanError::LocalStore(CorruptLocalData)).
    assert!(store.corrupt_stored_object(&n1_cid));
    let corrupt_err = block_on_ready(plan_gc_sweep_in_store_with_policy(
        &store,
        &BTreeSet::new(),
        &[GcRetention::from_shard_descriptor(built.descriptor())],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    ))
    .unwrap_err();
    assert!(matches!(
        corrupt_err,
        GcStorePlanError::LocalStore(LocalStoreError::CorruptLocalData(_))
    ));
}

#[test]
fn gc_sweep_planner_rejects_premature_finish_pending_lookup_and_hard_errors() {
    let (leaf_cid, _, leaf_env) = make_raw_object(&[], b"planner-leaf");
    let (root_cid, _, root_env) = make_raw_object(std::slice::from_ref(&leaf_cid), b"planner-root");
    let (second_root_cid, _, second_root_env) = make_raw_object(&[], b"planner-second-root");
    let (orphan_cid, _, _) = make_raw_object(&[], b"planner-orphan");

    let stored = vec![
        leaf_cid.clone(),
        root_cid.clone(),
        second_root_cid.clone(),
        orphan_cid.clone(),
    ];

    // 1. Premature finish before any next_lookup() must report incomplete reachability and
    //    never authorize sweeping.
    let premature = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[GcRetention::root(root_cid.clone())],
        ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    );
    assert!(!premature.is_complete());
    let plan_premature = premature.finish(&stored);
    assert!(!plan_premature.traversal_complete);
    assert!(plan_premature.hard_error().is_none());
    assert!(!plan_premature.can_sweep());
    assert!(!plan_premature.is_reachability_complete());
    assert!(plan_premature.sweep_cids.is_empty());
    assert!(!plan_premature.uncertain_cids.is_empty());

    // 2. Finish with an active pending_lookup must report incomplete reachability and
    //    never authorize sweeping.
    let mut pending = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[GcRetention::root(root_cid.clone())],
        ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    );
    assert_eq!(pending.next_lookup(), Some(root_cid.clone()));
    assert!(!pending.is_complete());
    let plan_pending = pending.finish(&stored);
    assert!(!plan_pending.traversal_complete);
    assert!(plan_pending.hard_error().is_none());
    assert!(!plan_pending.can_sweep());
    assert!(!plan_pending.is_reachability_complete());
    assert!(plan_pending.sweep_cids.is_empty());
    assert!(plan_pending.uncertain_cids.contains(&orphan_cid));
    assert!(plan_pending.uncertain_cids.contains(&root_cid));

    // 3. Premature finish mid-traversal (root processed, child still queued) must also fail closed.
    let mut mid = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[GcRetention::root(root_cid.clone())],
        ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    );
    assert_eq!(mid.next_lookup(), Some(root_cid.clone()));
    mid.record_envelope(&root_cid, Ok(Some(Cow::Borrowed(&root_env))))
        .unwrap();
    assert!(!mid.is_complete());
    let plan_mid = mid.finish(&stored);
    assert!(!plan_mid.traversal_complete);
    assert!(!plan_mid.can_sweep());
    assert!(!plan_mid.is_reachability_complete());
    assert!(plan_mid.sweep_cids.is_empty());
    assert!(plan_mid.uncertain_cids.contains(&leaf_cid));

    // 4. Hard lookup/validation error is sticky: even if the caller ignores the Err and tries to
    //    keep draining remaining retentions, next_lookup() halts, is_complete() stays false,
    //    and finish() reports the hard error without authorizing sweeping.
    let mut errored = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[
            GcRetention::root(root_cid.clone()),
            GcRetention::root(second_root_cid.clone()),
        ],
        ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    );
    assert_eq!(errored.next_lookup(), Some(root_cid.clone()));
    let hard_err = errored
        .record_envelope(
            &root_cid,
            Err(ObjectError::MalformedEncoding {
                detail: "corrupt retained envelope",
            }),
        )
        .unwrap_err();
    assert_eq!(
        hard_err,
        GcPlanError {
            at: root_cid.clone(),
            error: ObjectError::MalformedEncoding {
                detail: "corrupt retained envelope",
            },
        }
    );
    assert_eq!(errored.hard_error(), Some(&hard_err));
    assert!(!errored.is_complete());
    // Attempting to continue draining yields None and never clears the sticky hard error.
    assert_eq!(errored.next_lookup(), None);
    assert!(!errored.is_complete());
    // Calling record_envelope again also stays poisoned.
    assert_eq!(
        errored.record_envelope(&second_root_cid, Ok(Some(Cow::Borrowed(&second_root_env)))),
        Err(hard_err.clone())
    );
    let plan_errored = errored.finish(&stored);
    assert!(!plan_errored.traversal_complete);
    assert_eq!(plan_errored.hard_error(), Some(&hard_err));
    assert!(!plan_errored.can_sweep());
    assert!(!plan_errored.is_reachability_complete());
    assert!(plan_errored.sweep_cids.is_empty());
    assert!(plan_errored.live_cids.contains(&root_cid));
    assert!(!plan_errored.sweep_cids.contains(&root_cid));
    assert!(plan_errored.uncertain_cids.contains(&orphan_cid));

    // 5. Hard envelope validation failure (unsorted links / policy violation inside Ok(Some(env)))
    //    is equally sticky when finalizing.
    let tight_bounds = ObjectBounds {
        max_links: 0,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let mut bounds_errored = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[GcRetention::root(root_cid.clone())],
        tight_bounds,
        FormatPolicy::AllowDraft,
    );
    assert_eq!(bounds_errored.next_lookup(), Some(root_cid.clone()));
    let bounds_err = bounds_errored
        .record_envelope(&root_cid, Ok(Some(Cow::Borrowed(&root_env))))
        .unwrap_err();
    assert!(matches!(
        bounds_err.error,
        ObjectError::BoundsExceeded {
            limit: 0,
            actual: 1,
            ..
        }
    ));
    assert_eq!(bounds_errored.next_lookup(), None);
    let plan_bounds_err = bounds_errored.finish(&stored);
    assert!(!plan_bounds_err.can_sweep());
    assert!(!plan_bounds_err.is_reachability_complete());
    assert_eq!(plan_bounds_err.hard_error(), Some(&bounds_err));
    assert!(plan_bounds_err.sweep_cids.is_empty());

    // 6. Control: properly drained planner authorizes sweeping cleanly.
    let mut clean = GcSweepPlanner::new(
        &BTreeSet::new(),
        &[
            GcRetention::root(root_cid.clone()),
            GcRetention::root(second_root_cid.clone()),
        ],
        ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    );
    assert_eq!(clean.next_lookup(), Some(root_cid.clone()));
    clean
        .record_envelope(&root_cid, Ok(Some(Cow::Borrowed(&root_env))))
        .unwrap();
    assert_eq!(clean.next_lookup(), Some(leaf_cid.clone()));
    clean
        .record_envelope(&leaf_cid, Ok(Some(Cow::Borrowed(&leaf_env))))
        .unwrap();
    assert_eq!(clean.next_lookup(), Some(second_root_cid.clone()));
    clean
        .record_envelope(&second_root_cid, Ok(Some(Cow::Borrowed(&second_root_env))))
        .unwrap();
    assert_eq!(clean.next_lookup(), None);
    assert!(clean.is_complete());
    let plan_clean = clean.finish(&stored);
    assert!(plan_clean.traversal_complete);
    assert!(plan_clean.hard_error().is_none());
    assert!(plan_clean.can_sweep());
    assert!(plan_clean.is_reachability_complete());
    assert_eq!(plan_clean.sweep_cids, vec![orphan_cid]);
    assert!(plan_clean.uncertain_cids.is_empty());
}
