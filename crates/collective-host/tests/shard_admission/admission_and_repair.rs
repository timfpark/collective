//! Incremental admission, cross-edition reuse, and in-place repair at capacity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::{
    SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE,
    ShardAdmissionOptions,
};
use collective_object::{Cid, FormatPolicy, ShardBounds, ShardFormat, build_shard};
use collective_runtime::{Clock, ManualClock};
use collective_storage::{LocalStore, MemoryLocalStore, ShardStructuralStatus};
use collective_transport::{Bytes, LoopbackPeerTransport};

use crate::harness::{
    OakCedarFixture, RecordingFetchSource, block_on_ready, encode_exact_len_object, entry,
    expected_new_shard_metadata_bytes, make_host, peer,
};

#[test]
fn oak_cedar_overlapping_diamond_incremental_admission_and_cross_edition_reuse() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Budget equals EXACT deduplicated S1 + S2 footprint (9,300 object bytes +
    // exact net metadata bytes) — 1,000 B LESS than naive 5,900 + 4,400!
    let exact_budget = 9_300 + meta_s1 + meta_s2;
    let store = Arc::new(MemoryLocalStore::new(exact_budget));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // Step 1: Oak acquires S1 from empty storage.
    let src_s1 = fixture.fetch_source("cedar");
    let out_s1 = block_on_ready(oak.admit_shard(
        fixture.s1.shard_id(),
        &src_s1,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S1 admission succeeds");

    assert_eq!(out_s1.reserved_missing_object_bytes, 5_900);
    assert_eq!(out_s1.reserved_repair_object_bytes, 0);
    assert_eq!(out_s1.reserved_metadata_bytes, meta_s1);
    assert_eq!(out_s1.reserved_delta_bytes, 5_900 + meta_s1);
    assert_eq!(out_s1.accepted_object_delta_bytes, 5_900);
    assert_eq!(out_s1.accepted_metadata_delta_bytes, meta_s1);
    assert_eq!(out_s1.accepted_storage_delta_bytes, 5_900 + meta_s1);
    assert!(out_s1.deduplicated_objects.is_empty());
    assert_eq!(out_s1.fetched_missing_objects.len(), 5);
    assert!(out_s1.flushed);
    assert_eq!(
        out_s1.structural_report.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![fixture.n2.cid().clone()],
        }
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());

    // Step 2: Oak acquires overlapping S2 — must reserve & store ONLY 3,400
    // object bytes (N2 + L3), NOT 4,400, plus exact net metadata bytes!
    let src_s2 = fixture.fetch_source("cedar");
    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &src_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 incremental admission fits exact deduplicated budget");

    assert_eq!(out_s2.reserved_missing_object_bytes, 3_400);
    assert_eq!(out_s2.reserved_repair_object_bytes, 0);
    assert_eq!(out_s2.reserved_metadata_bytes, meta_s2);
    assert_eq!(out_s2.reserved_delta_bytes, 3_400 + meta_s2);
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);
    assert_eq!(out_s2.accepted_metadata_delta_bytes, meta_s2);
    assert_eq!(out_s2.accepted_storage_delta_bytes, 3_400 + meta_s2);
    assert_eq!(
        out_s2.deduplicated_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert_eq!(
        out_s2.fetched_missing_objects,
        BTreeSet::from([fixture.n2.cid().clone(), fixture.l3.cid().clone()])
    );
    assert!(!src_s2.fetched_objects().contains(fixture.d.cid()));
    assert_eq!(
        out_s2.structural_report.status,
        ShardStructuralStatus::CompleteCopy
    );

    let usage = store.usage_snapshot();
    assert_eq!(usage.durable_object_bytes, 9_300);
    assert_eq!(usage.durable_metadata_bytes, meta_s1 + meta_s2);
    assert_eq!(usage.durable_utilization_bps(), Some(10_000));
    assert!(usage.is_within_budget());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());

    // Step 3: Edit R1 -> R2 touching only L1 -> L1' (2100 B), N1' (400 B),
    // R2 (500 B). S2 keeps the identical ShardId; S1' reuses D and L2 and
    // reserves only 3,000 incremental object bytes!
    let l1_prime = encode_exact_len_object(&[], 2_100, 0x19);
    let n1_prime = encode_exact_len_object(
        &[
            fixture.d.cid().clone(),
            l1_prime.cid().clone(),
            fixture.l2.cid().clone(),
        ],
        400,
        0xB1,
    );
    let r2 = encode_exact_len_object(
        &[n1_prime.cid().clone(), fixture.n2.cid().clone()],
        500,
        0xF2,
    );
    let s1_prime = build_shard(
        ShardFormat::DRAFT_V1,
        [&r2, &n1_prime, &l1_prime, &fixture.l2, &fixture.d]
            .into_iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [r2.cid().clone()],
        [fixture.n2.cid().clone()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("S1' builds");
    let meta_s1_prime = expected_new_shard_metadata_bytes(&s1_prime);

    // Raise budget by exact S1' incremental delta (3,000 + meta_s1_prime).
    store
        .set_budget(exact_budget + 3_000 + meta_s1_prime)
        .unwrap();

    let mut src_r2 = RecordingFetchSource::new(peer("cedar"));
    src_r2.add_built_shard(&s1_prime);
    src_r2.objects.insert(
        l1_prime.cid().clone(),
        Bytes::copy_from_slice(l1_prime.raw_bytes()),
    );
    src_r2.objects.insert(
        n1_prime.cid().clone(),
        Bytes::copy_from_slice(n1_prime.raw_bytes()),
    );
    src_r2
        .objects
        .insert(r2.cid().clone(), Bytes::copy_from_slice(r2.raw_bytes()));

    let out_s1_prime = block_on_ready(oak.admit_shard(
        s1_prime.shard_id(),
        &src_r2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S1' incremental admission succeeds");

    assert_eq!(out_s1_prime.reserved_missing_object_bytes, 3_000);
    assert_eq!(out_s1_prime.accepted_object_delta_bytes, 3_000);
    assert_eq!(
        out_s1_prime.deduplicated_objects,
        BTreeSet::from([fixture.d.cid().clone(), fixture.l2.cid().clone()])
    );
    assert_eq!(
        out_s1_prime.fetched_missing_objects,
        BTreeSet::from([
            r2.cid().clone(),
            n1_prime.cid().clone(),
            l1_prime.cid().clone(),
        ])
    );

    // Releasing obsolete S1 reclaims R1, N1, L1 (2,900 B) and S1's metadata
    // while preserving shared L2, D, S1', and S2.
    let rel = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(
        rel.deleted_objects.iter().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n1.cid().clone(),
            fixture.l1.cid().clone(),
        ])
    );
    assert_eq!(rel.reclaimed_object_bytes, 2_900);
    assert_eq!(rel.reclaimed_metadata_bytes, meta_s1);
    assert!(block_on_ready(oak.is_shard_durably_retained(s1_prime.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
}

#[test]
fn multipage_manifest_admission_and_release_over_peer_transport() {
    // 34 leaf objects + 1 root object = 35 objects (> DRAFT_V1_LEAF_CAPACITY = 32),
    // forcing a depth-1 canonical Merkle manifest (1 internal root + 2 leaves = 3 pages).
    let mut leaves = Vec::with_capacity(34);
    for i in 0u8..34 {
        leaves.push(encode_exact_len_object(&[], 200, i.wrapping_add(1)));
    }
    let leaf_cids: Vec<Cid> = leaves.iter().map(|o| o.cid().clone()).collect();
    let root = encode_exact_len_object(&leaf_cids, 1_500, 0xFE);

    let mut all_objs = leaves;
    all_objs.push(root.clone());

    let built = build_shard(
        ShardFormat::DRAFT_V1,
        all_objs
            .iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [root.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("35-object multi-page shard builds");
    assert_eq!(built.manifest().depth(), 1);
    assert_eq!(built.manifest().pages().len(), 3);

    let expected_obj_bytes = 34 * 200 + 1_500;
    let expected_meta_bytes = expected_new_shard_metadata_bytes(&built);

    // Host Cedar stores all 35 objects durably and serves OP_GET_OBJECT over
    // LoopbackPeerTransport.
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    for o in &all_objs {
        block_on_ready(cedar_store.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(cedar_store.flush()).unwrap();
    let cedar = make_host(
        "cedar",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        cedar_store,
    );
    transport.register_peer(peer("cedar"), cedar.peer_handler());

    // Host Oak has exact budget for the 35 objects + descriptor + 3 manifest
    // pages + retention metadata.
    let oak_store = Arc::new(MemoryLocalStore::new(
        expected_obj_bytes + expected_meta_bytes,
    ));
    let oak = make_host(
        "oak",
        vec![peer("cedar")],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&oak_store),
    );

    let descriptors = BTreeMap::from([(
        built.shard_id().clone(),
        Bytes::copy_from_slice(built.descriptor_bytes()),
    )]);
    let manifest_pages = built
        .manifest()
        .pages()
        .iter()
        .map(|(cid, raw)| (cid.clone(), Bytes::copy_from_slice(raw)))
        .collect();
    let peer_source = oak.peer_object_fetch_source(descriptors, manifest_pages);

    let outcome = block_on_ready(oak.admit_shard(
        built.shard_id(),
        &peer_source,
        &ShardAdmissionOptions::new(),
    ))
    .expect("multi-page shard admits cleanly over live OP_GET_OBJECT peer transport");

    assert_eq!(outcome.reserved_missing_object_bytes, expected_obj_bytes);
    assert_eq!(outcome.reserved_metadata_bytes, expected_meta_bytes);
    assert_eq!(outcome.accepted_object_delta_bytes, expected_obj_bytes);
    assert_eq!(outcome.accepted_metadata_delta_bytes, expected_meta_bytes);
    assert_eq!(outcome.fetched_missing_objects.len(), 35);
    assert_eq!(
        oak_store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(built.shard_id())).unwrap());

    // Release reclaims all 35 objects, all 3 manifest pages, descriptor, and
    // retention record cleanly!
    let released = block_on_ready(oak.release_shard(built.shard_id())).unwrap();
    assert_eq!(released.deleted_objects.len(), 35);
    assert_eq!(released.deleted_manifest_pages.len(), 3);
    assert_eq!(released.reclaimed_object_bytes, expected_obj_bytes);
    assert_eq!(released.reclaimed_metadata_bytes, expected_meta_bytes);
    assert_eq!(oak_store.usage_snapshot().durable_bytes(), 0);
}

#[test]
fn corrupt_local_data_repairs_in_place_at_zero_net_growth_even_at_capacity() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);
    let pin_bytes = collective_storage::pin_record_bytes(fixture.r1.cid());

    // Exact 100% capacity for S1 + independent pin on R1 (0 bytes free!).
    let budget_s1_full = 5_900 + meta_s1 + pin_bytes;
    let store = Arc::new(MemoryLocalStore::new(budget_s1_full));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    block_on_ready(store.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let src_init = fixture.fetch_source("cedar");
    block_on_ready(oak.admit_shard(
        fixture.s1.shard_id(),
        &src_init,
        &ShardAdmissionOptions::new(),
    ))
    .expect("initial S1 admission fills exact budget");

    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Flip a bit in locally stored D (1,000 B -> still 1,000 B, CorruptLocalData).
    assert!(store.corrupt_stored_object(fixture.d.cid()));
    assert!(!block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s1.shard_id())).unwrap());

    // In-place repair of S1 at 100.00% capacity (0 bytes free!) must reserve 0
    // bytes, fetch ONLY D, never quarantine S1, and never evict pin R1.
    let src_repair = fixture.fetch_source("cedar");
    let repaired = block_on_ready(oak.repair_shard(
        fixture.s1.shard_id(),
        &src_repair,
        &ShardAdmissionOptions::new(),
    ))
    .expect("same-length in-place repair succeeds at 100% capacity");

    assert_eq!(repaired.reserved_delta_bytes, 0);
    assert_eq!(repaired.reserved_missing_object_bytes, 0);
    assert_eq!(repaired.reserved_repair_object_bytes, 0);
    assert_eq!(repaired.reserved_metadata_bytes, 0);
    assert_eq!(repaired.accepted_storage_delta_bytes, 0);
    assert_eq!(repaired.accepted_object_delta_bytes, 0);
    assert_eq!(
        repaired.repaired_corrupt_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert!(repaired.fetched_missing_objects.is_empty());
    assert_eq!(src_repair.fetched_objects(), vec![fixture.d.cid().clone()]);
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(store.is_pinned(fixture.r1.cid())).unwrap());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Now corrupt shared diamond D again and admit overlapping S2 with budget
    // sized for ONLY N2 + L3 (3,400 B) + meta(S2) (zero extra bytes for D!).
    assert!(store.corrupt_stored_object(fixture.d.cid()));
    store.set_budget(budget_s1_full + 3_400 + meta_s2).unwrap();

    let src_s2 = fixture.fetch_source("cedar");
    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &src_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 admission repairs shared diamond D in place at 0 net growth");

    assert_eq!(out_s2.reserved_missing_object_bytes, 3_400);
    assert_eq!(out_s2.reserved_repair_object_bytes, 0);
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);
    assert_eq!(
        out_s2.repaired_corrupt_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert_eq!(
        out_s2.fetched_missing_objects,
        BTreeSet::from([fixture.n2.cid().clone(), fixture.l3.cid().clone()])
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(store.is_pinned(fixture.r1.cid())).unwrap());
}

#[test]
fn exact_capacity_metadata_corruption_repairs_in_place_at_zero_net_metadata_growth() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let exact_budget = 5_900 + meta_s1;
    let store = Arc::new(MemoryLocalStore::new(exact_budget));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));
    let src = fixture.fetch_source("cedar");

    // 1. Admit S1 to exact 100% capacity (0 available bytes).
    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // 2. Corrupt S1's descriptor, manifest page, AND retention record via
    //    MemoryLocalStore::corrupt_metadata while keeping exact 100% capacity.
    assert!(store.corrupt_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
    ));
    for page_cid in fixture.s1.manifest().pages().keys() {
        assert!(store.corrupt_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
        ));
    }
    assert!(store.corrupt_metadata(
        &SHARD_RETENTION_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
    ));
    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert!(
        block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).is_err(),
        "corrupt retention metadata surfaces CorruptLocalData until repaired"
    );

    // 3. Repair S1 in place at 0 available bytes: exact net metadata delta is 0!
    let repaired = block_on_ready(oak.repair_shard(
        fixture.s1.shard_id(),
        &src,
        &ShardAdmissionOptions::new(),
    ))
    .expect("in-place metadata corruption repair must succeed at exact capacity");

    assert_eq!(repaired.reserved_metadata_bytes, 0);
    assert_eq!(repaired.reserved_delta_bytes, 0);
    assert_eq!(repaired.accepted_metadata_delta_bytes, 0);
    assert_eq!(repaired.accepted_storage_delta_bytes, 0);
    assert_eq!(repaired.deduplicated_objects.len(), 5);
    assert!(repaired.fetched_missing_objects.is_empty());
    assert!(repaired.repaired_corrupt_objects.is_empty());
    assert!(repaired.flushed);
    assert!(store.usage_snapshot().is_within_budget());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
}
