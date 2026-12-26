//! Bounded wire intake, peer and publisher fault attribution, and shard quarantine.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_host::{
    FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, Host, HostCapabilities,
    HostConfig, SHARD_QUARANTINE_NAMESPACE, ShardAcceptanceCapKind, ShardAcceptanceCaps,
    ShardAdmissionError, ShardAdmissionOptions, ShardFetchError, ShardIntakeCaps,
    ShardQuarantineReason,
};
use collective_object::{
    Cid, CidVersion, FormatPolicy, HashAlgorithm, ShardBounds, ShardDescriptor,
    ShardDescriptorVersion, ShardError, ShardFormat, ShardId, ShardRecordKind, ShardTotals,
    build_shard, encode_shard_descriptor,
};
use collective_runtime::{
    ChaCha20RngSource, Clock, ManualClock, RngSource, TaskGroup, TaskSpawner,
};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, ShardVerificationError, ShardVerificationFault,
};
use collective_transport::{Bytes, LoopbackPeerTransport, PeerTransport, TransportError};

use crate::harness::{
    OakCedarFixture, RecordingFetchSource, ScriptedFetchSource, ScriptedObjectReply, TestSpawner,
    block_on_ready, encode_exact_len_object, encode_malformed_envelope_object,
    encode_unknown_envelope_object, entry, expected_new_shard_metadata_bytes, make_host, peer,
};

#[test]
fn peer_cid_failures_unsolicited_duplicate_rejection_and_bounded_caps() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Exact budget for S1 + S2 — failed corrupt wire bytes MUST NOT consume
    // incremental storage reservation delta_bytes!
    let store = Arc::new(MemoryLocalStore::new(9_300 + meta_s1 + meta_s2));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // Script hostile peers for S1:
    // - bad-desc serves bit-flipped descriptor (IntegrityMismatch)
    // - bad-page serves bit-flipped manifest page (IntegrityMismatch)
    // - bad-unsolicited serves N2 (stop_boundary, NOT in M(S1)!)
    // - bad-corrupt serves bit-flipped L1 (IntegrityMismatch)
    // - honest cedar serves valid remaining records/objects!
    let scripted = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    let mut bad_desc = fixture.s1.descriptor_bytes().to_vec();
    bad_desc[0] ^= 0xFF;
    scripted
        .descriptor_replies
        .lock()
        .unwrap()
        .push_back(Ok(FetchedShardRecord::new(
            Some(peer("bad-desc")),
            bad_desc,
        )));

    let m1_raw = fixture
        .s1
        .manifest()
        .pages()
        .get(fixture.s1.descriptor().manifest_root())
        .unwrap();
    let mut bad_page = m1_raw.clone();
    bad_page[0] ^= 0xFF;
    scripted
        .manifest_replies
        .lock()
        .unwrap()
        .push_back(Ok(FetchedShardRecord::new(
            Some(peer("bad-page")),
            bad_page,
        )));

    // Unsolicited object N2 (outside M(S1))
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-unsolicited")),
            fixture.n2.cid().clone(),
            fixture.n2.raw_bytes().to_vec(),
        )));

    // Honest NotFound failover (peer must NOT be penalized!)
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Err(ShardFetchError::from_peer(
            peer("honest-missing"),
            TransportError::NotFound,
        )));

    // Oversized raw object exceeding normative max_raw_object_bytes (RawRecordTooLarge)
    let custom_bounds = ShardBounds {
        max_raw_object_bytes: 4_096,
        ..ShardBounds::DRAFT_DEFAULT
    };
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-oversize")),
            fixture.l1.cid().clone(),
            vec![0xBB; 4_097],
        )));

    // Bit-flipped L1
    let mut bad_l1 = fixture.l1.raw_bytes().to_vec();
    let last_idx = bad_l1.len() - 1;
    bad_l1[last_idx] ^= 0x01;
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-corrupt")),
            fixture.l1.cid().clone(),
            bad_l1,
        )));

    let out_s1 = block_on_ready(
        oak.admit_shard(
            fixture.s1.shard_id(),
            &scripted,
            &ShardAdmissionOptions::new()
                .with_shard_bounds(custom_bounds)
                .with_intake_caps(
                    ShardIntakeCaps::new()
                        .with_max_retries_per_item(5)
                        .with_max_total_retries(10),
                ),
        ),
    )
    .expect("S1 recovers from corrupt/oversized/unsolicited peers within bounded retries");

    assert_eq!(out_s1.telemetry.cid_integrity_failures, 3);
    assert_eq!(out_s1.telemetry.raw_record_too_large_failures, 1);
    assert_eq!(out_s1.telemetry.unsolicited_objects_rejected, 1);
    assert_eq!(out_s1.telemetry.total_retries, 6);
    assert_eq!(
        out_s1.telemetry.penalized_peers,
        BTreeSet::from([
            peer("bad-desc"),
            peer("bad-page"),
            peer("bad-unsolicited"),
            peer("bad-oversize"),
            peer("bad-corrupt"),
        ])
    );
    assert!(
        !out_s1
            .telemetry
            .penalized_peers
            .contains(&peer("honest-missing"))
    );
    assert!(!out_s1.telemetry.penalized_peers.contains(&peer("cedar")));
    assert_eq!(out_s1.accepted_object_delta_bytes, 5_900);
    assert!(out_s1.telemetry.wire_bytes_received > 5_900);

    // Now admit S2 with duplicate object rejection:
    // - bad-dup-local pushes already-intact local D (deduplicated in Stage 2!)
    // - bad-dup-batch pushes N2 twice in the same batch!
    // - honest cedar finishes L3 cleanly!
    let scripted_s2 = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    scripted_s2
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-dup-local")),
            fixture.d.cid().clone(),
            fixture.d.raw_bytes().to_vec(),
        )));
    scripted_s2
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::batch(
            Some(peer("bad-dup-batch")),
            vec![
                FetchedShardObject::new(fixture.n2.cid().clone(), fixture.n2.raw_bytes().to_vec()),
                FetchedShardObject::new(fixture.n2.cid().clone(), fixture.n2.raw_bytes().to_vec()),
            ],
        )));

    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &scripted_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 rejects duplicate objects and completes from honest peer");

    assert_eq!(out_s2.telemetry.duplicate_objects_rejected, 2);
    assert_eq!(
        out_s2.telemetry.penalized_peers,
        BTreeSet::from([peer("bad-dup-local"), peer("bad-dup-batch")])
    );
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);

    // Retry exhaustion must roll back uncommitted writes and NEVER quarantine.
    let store_exhaust = Arc::new(MemoryLocalStore::unlimited());
    let clock2 = Arc::new(ManualClock::new());
    let transport2 = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock2) as Arc<dyn Clock>
    ));
    let host_exhaust = make_host(
        "exhaust",
        Vec::new(),
        transport2,
        clock2,
        Arc::clone(&store_exhaust),
    );
    let exhaust_src = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    let mut corrupt_n2 = fixture.n2.raw_bytes().to_vec();
    corrupt_n2[0] ^= 0x42;
    for p in ["p1", "p2", "p3"] {
        exhaust_src
            .object_replies
            .lock()
            .unwrap()
            .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
                Some(peer(p)),
                fixture.n2.cid().clone(),
                corrupt_n2.clone(),
            )));
    }
    let exhaust_err = block_on_ready(
        host_exhaust.admit_shard(
            fixture.s2.shard_id(),
            &exhaust_src,
            &ShardAdmissionOptions::new().with_intake_caps(
                ShardIntakeCaps::new()
                    .with_max_retries_per_item(2)
                    .with_max_total_retries(2),
            ),
        ),
    )
    .expect_err("exhausted retries must fail");
    assert!(matches!(
        exhaust_err,
        ShardAdmissionError::PeerFetchExhausted { .. }
    ));
    assert!(!exhaust_err.is_quarantined());
    assert!(!block_on_ready(host_exhaust.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert_eq!(store_exhaust.usage_snapshot().live_bytes(), 0);

    // Wire intake budget exhaustion (separate from delta_bytes) must abort
    // cleanly without quarantining ShardId.
    let wire_src = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    wire_src
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("junk-peer")),
            fixture.l3.cid().clone(),
            vec![0xAA; 5_000],
        )));
    let wire_err = block_on_ready(
        host_exhaust.admit_shard(
            fixture.s2.shard_id(),
            &wire_src,
            &ShardAdmissionOptions::new()
                .with_intake_caps(ShardIntakeCaps::new().with_max_total_wire_bytes(3_000)),
        ),
    )
    .expect_err("exceeding max_total_wire_bytes must abort");
    assert!(matches!(
        wire_err,
        ShardAdmissionError::WireIntakeBudgetExceeded { .. }
    ));
    assert!(!wire_err.is_quarantined());
    assert!(!block_on_ready(host_exhaust.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert_eq!(store_exhaust.usage_snapshot().live_bytes(), 0);
}

#[test]
fn rejected_batch_accounts_entire_received_batch_wire_bytes_before_breaking() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let s2_desc_len = fixture.s2.descriptor_bytes().len() as u64;
    let s2_manifest_len: u64 = fixture
        .s2
        .manifest()
        .pages()
        .values()
        .map(|p| p.len() as u64)
        .sum();

    // Small invalid first item (16 B) + large trailing payload (4,000 B) = 4,016 B.
    // Ceiling allows descriptor + manifest + 500 B: first item alone would fit,
    // but the full received batch pushes cumulative intake over max_total_wire_bytes.
    let wire_limit = s2_desc_len + s2_manifest_len + 500;
    let trailing_bytes = Bytes::from(vec![0xABu8; 4_000]);

    // Case A: small unsolicited first item + large trailing item.
    let store_a = Arc::new(MemoryLocalStore::unlimited());
    let oak_a = make_host(
        "oak-wire-a",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_a),
    );
    let scripted_a = ScriptedFetchSource::new(fixture.fetch_source("honest-cedar"));
    scripted_a
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("flood-peer")),
            items: vec![
                FetchedShardObject {
                    cid: Cid::from_draft_sha256(b"unsolicited-small-item"),
                    raw_bytes: Bytes::from(vec![0x01u8; 16]),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: trailing_bytes.clone(),
                },
            ],
        }));
    // Even if a valid retry batch is queued behind it, admission MUST stop on
    // WireIntakeBudgetExceeded instead of retrying!
    scripted_a
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("honest-cedar")),
            items: vec![
                FetchedShardObject {
                    cid: fixture.d.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.d.raw_bytes()),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.l3.raw_bytes()),
                },
                FetchedShardObject {
                    cid: fixture.n2.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.n2.raw_bytes()),
                },
            ],
        }));

    let opts = ShardAdmissionOptions::new()
        .with_intake_caps(ShardIntakeCaps::new().with_max_total_wire_bytes(wire_limit));
    let err_a = block_on_ready(oak_a.admit_shard(fixture.s2.shard_id(), &scripted_a, &opts))
        .expect_err("oversized rejected batch must trigger WireIntakeBudgetExceeded");
    match err_a {
        ShardAdmissionError::WireIntakeBudgetExceeded {
            received_bytes,
            limit_bytes,
            telemetry,
            ..
        } => {
            assert_eq!(limit_bytes, wire_limit);
            assert_eq!(received_bytes, s2_desc_len + s2_manifest_len + 4_016);
            assert_eq!(telemetry.object_wire_bytes, 4_016);
            assert_eq!(telemetry.total_retries, 0);
        }
        other => panic!("expected WireIntakeBudgetExceeded, got {other:?}"),
    }
    assert_eq!(store_a.usage_snapshot().live_bytes(), 0);

    // Case B: small corrupt first item + large trailing item.
    let store_b = Arc::new(MemoryLocalStore::unlimited());
    let oak_b = make_host(
        "oak-wire-b",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&store_b),
    );
    let scripted_b = ScriptedFetchSource::new(fixture.fetch_source("honest-cedar"));
    scripted_b
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("corrupt-peer")),
            items: vec![
                FetchedShardObject {
                    cid: fixture.d.cid().clone(),
                    raw_bytes: Bytes::from(vec![0xFFu8; 16]),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: trailing_bytes,
                },
            ],
        }));
    let err_b = block_on_ready(oak_b.admit_shard(fixture.s2.shard_id(), &scripted_b, &opts))
        .expect_err("corrupt first item with large trailing payload must exceed wire cap");
    assert!(matches!(
        err_b,
        ShardAdmissionError::WireIntakeBudgetExceeded {
            received_bytes,
            limit_bytes,
            ..
        } if received_bytes == s2_desc_len + s2_manifest_len + 4_016 && limit_bytes == wire_limit
    ));
}

#[test]
fn cid_valid_length_lies_discarded_pre_storage_quarantined_and_peer_unpenalized() {
    let fixture = OakCedarFixture::build();
    let bounds = ShardBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    // Dishonest publisher under-reports L3 as 500 B when real L3 is 3,000 B!
    let s2_under_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 1_000),
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 500), // LIE: actual is 3,000!
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .expect("dishonest descriptor builds");

    // Store headroom is ONLY 2,500 B (smaller than real L3's 3,000 B, larger
    // than the lied delta_bytes = 1,900 + meta + quarantine record!).
    // Verifies: (1) wire cap stays normative max_raw_object_bytes (NOT 500 or
    // delta_bytes), (2) honest peer's 3,000 B pass CID check and are discarded
    // BEFORE LocalStore::put_object, (3) uncommitted N2/D are rolled back,
    // (4) ShardId is durably quarantined, (5) honest peer is NOT penalized!
    let store = Arc::new(MemoryLocalStore::new(2_600));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    let mut src = RecordingFetchSource::new(peer("honest-cedar"));
    src.add_built_shard(&s2_under_lie);
    for (cid, raw) in &fixture.objects {
        src.objects.insert(cid.clone(), raw.clone());
    }

    let err = block_on_ready(oak.admit_shard(
        s2_under_lie.shard_id(),
        &src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("under-reported length lie must be rejected");

    // Per-object wire intake cap MUST have been normative max_raw_object_bytes.
    assert!(!src.observed_max_bytes().is_empty());
    assert!(
        src.observed_max_bytes()
            .iter()
            .all(|&cap| cap == bounds.max_raw_object_bytes)
    );

    match &err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch {
                    expected: 500,
                    actual: 3_000,
                    ..
                })
            ));
            assert_eq!(err.fault_attribution(), ShardVerificationFault::Publisher);
            assert!(*quarantined);
            assert!(*quarantine_persisted);
            // Honest serving peer MUST NOT be penalized!
            assert!(telemetry.penalized_peers.is_empty());
            assert_eq!(telemetry.peer_faults, 0);
        }
        other => panic!("expected publisher EntryByteLengthMismatch, got {other:?}"),
    }

    // L3 was discarded pre-storage, uncommitted D/N2 were rolled back, and
    // zero edition objects remain in LocalStore!
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);
    assert_eq!(store.usage_snapshot().durable_object_bytes, 0);
    assert!(!block_on_ready(oak.is_shard_durably_retained(s2_under_lie.shard_id())).unwrap());

    // Durable quarantine persists across Host restart on the same LocalStore
    // and rejects re-admission with ZERO peer fetches!
    let restarted_oak = make_host(
        "oak-restarted",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );
    let q_rec = block_on_ready(restarted_oak.shard_quarantine_record(s2_under_lie.shard_id()))
        .unwrap()
        .expect("quarantine record persisted durably");
    assert_eq!(q_rec.reason, ShardQuarantineReason::EntryByteLengthMismatch);

    let probe_src = RecordingFetchSource::new(peer("honest-cedar"));
    let re_err = block_on_ready(restarted_oak.admit_shard(
        s2_under_lie.shard_id(),
        &probe_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("quarantined ShardId must be rejected immediately");
    assert!(matches!(
        re_err,
        ShardAdmissionError::Quarantined { record, .. }
            if record.reason == ShardQuarantineReason::EntryByteLengthMismatch
    ));
    assert!(probe_src.fetched_objects().is_empty());

    // Over-reported remote length lie (manifest claims 4,000 B, actual L3 is 3,000 B)
    let store_over = Arc::new(MemoryLocalStore::unlimited());
    let over_host = make_host(
        "over-lie",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_over),
    );
    let s2_over_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 1_000),
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 4_000), // LIE: actual is 3,000!
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut over_src = RecordingFetchSource::new(peer("honest-cedar"));
    over_src.add_built_shard(&s2_over_lie);
    for (cid, raw) in &fixture.objects {
        over_src.objects.insert(cid.clone(), raw.clone());
    }
    let over_err = block_on_ready(over_host.admit_shard(
        s2_over_lie.shard_id(),
        &over_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("over-reported length lie must quarantine");
    assert!(over_err.is_quarantined());
    assert!(over_err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(store_over.usage_snapshot().live_object_bytes, 0);

    // Also verify local-dedup Stage 2c length contradiction: pre-store intact
    // D (1,000 B), then present a manifest claiming D is 999 B -> quarantined
    // immediately in Stage 2c with ZERO object fetches!
    let store_local = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(store_local.put_object(fixture.d.cid(), Arc::from(fixture.d.raw_bytes())))
        .unwrap();
    block_on_ready(store_local.flush()).unwrap();
    let local_host = make_host("local-lie", Vec::new(), transport, clock, store_local);

    let s2_local_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 999), // contradicts intact local D!
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 3_000),
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut local_src = RecordingFetchSource::new(peer("honest-cedar"));
    local_src.add_built_shard(&s2_local_lie);
    let local_err = block_on_ready(local_host.admit_shard(
        s2_local_lie.shard_id(),
        &local_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("local intact object length contradiction must quarantine");
    assert!(local_err.is_quarantined());
    assert!(local_src.fetched_objects().is_empty());
    assert!(local_err.telemetry().unwrap().penalized_peers.is_empty());
}

#[test]
fn local_intact_object_exceeding_max_raw_object_bytes_quarantines_publisher_without_fetch() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Pre-store an intact 2,000 B object locally, then configure shard admission
    // with a tighter 1,024 B max_raw_object_bytes bound and a dishonest manifest
    // claiming the object is 512 B (in-bounds).
    let big_obj = encode_exact_len_object(&[], 2_000, 0x77);
    let store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(store.put_object(big_obj.cid(), Arc::from(big_obj.raw_bytes()))).unwrap();
    block_on_ready(store.flush()).unwrap();

    let tight_bounds = ShardBounds {
        max_raw_object_bytes: 1_024,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let dishonest = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(big_obj.cid(), 512)],
        [big_obj.cid().clone()],
        [],
        &tight_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("dishonest in-bounds manifest encodes");

    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));
    let mut src = RecordingFetchSource::new(peer("honest-cedar"));
    src.add_built_shard(&dishonest);

    let opts = ShardAdmissionOptions::new().with_shard_bounds(tight_bounds);
    let err = block_on_ready(oak.admit_shard(dishonest.shard_id(), &src, &opts))
        .expect_err("CID-verified local length contradiction must quarantine publisher");

    match err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch {
                    expected: 512,
                    actual: 2_000,
                    ..
                })
            ));
            assert!(quarantined);
            assert!(quarantine_persisted);
            assert!(telemetry.penalized_peers.is_empty());
            assert_eq!(telemetry.object_wire_bytes, 0);
        }
        other => panic!("expected quarantined EntryByteLengthMismatch, got {other:?}"),
    }

    assert!(
        src.fetched_objects().is_empty(),
        "must perform ZERO object fetches when local intact object proves length lie"
    );
    let record = block_on_ready(oak.shard_quarantine_record(dishonest.shard_id()))
        .unwrap()
        .expect("quarantine record persisted");
    assert_eq!(
        record.reason,
        ShardQuarantineReason::EntryByteLengthMismatch
    );
}

#[test]
fn omitted_children_quarantines_while_unknown_children_and_acceptance_caps_never_quarantine() {
    let fixture = OakCedarFixture::build();
    let bounds = ShardBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let store = Arc::new(MemoryLocalStore::unlimited());
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // A. ADR 0014 walkthrough S2_bad: manifest omits required child L3 of N2!
    let s2_bad = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(fixture.n2.cid(), 400)],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut bad_src = RecordingFetchSource::new(peer("honest-cedar"));
    bad_src.add_built_shard(&s2_bad);
    for (cid, raw) in &fixture.objects {
        bad_src.objects.insert(cid.clone(), raw.clone());
    }

    let bad_err =
        block_on_ready(oak.admit_shard(s2_bad.shard_id(), &bad_src, &ShardAdmissionOptions::new()))
            .expect_err("S2_bad omitting L3 must fail structural audit");
    match &bad_err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::OmittedChild { parent, child }
                    if parent == fixture.n2.cid() && child == fixture.l3.cid()
            ));
            assert!(*quarantined);
            assert!(*quarantine_persisted);
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected OmittedChild publisher fault, got {other:?}"),
    }
    assert!(block_on_ready(oak.is_shard_quarantined(s2_bad.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_durably_retained(s2_bad.shard_id())).unwrap());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // B. Malformed ObjectEnvelope (post-CID writer fault) -> quarantined, peer unpenalized.
    let (mal_cid, mal_raw) = encode_malformed_envelope_object(fixture.d.cid());
    let mal_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(&mal_cid, mal_raw.len() as u64)],
        [mal_cid.clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut mal_src = RecordingFetchSource::new(peer("honest-cedar"));
    mal_src.add_built_shard(&mal_shard);
    mal_src.objects.insert(mal_cid, Bytes::from(mal_raw));

    let mal_err = block_on_ready(oak.admit_shard(
        mal_shard.shard_id(),
        &mal_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("malformed object envelope must quarantine");
    assert!(mal_err.is_quarantined());
    assert!(mal_err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // C. UnknownChildren (unfamiliar envelope_version 0x7E) -> NEVER
    //    quarantined, NEVER claimed structurally complete or durably retained,
    //    honest peer unpenalized, uncommitted writes cleaned up!
    let (unk_cid, unk_raw) = encode_unknown_envelope_object(b"future-v2-envelope-bytes");
    let unk_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(&unk_cid, unk_raw.len() as u64)],
        [unk_cid.clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut unk_src = RecordingFetchSource::new(peer("honest-cedar"));
    unk_src.add_built_shard(&unk_shard);
    unk_src
        .objects
        .insert(unk_cid.clone(), Bytes::from(unk_raw));

    let unk_err = block_on_ready(oak.admit_shard(
        unk_shard.shard_id(),
        &unk_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("UnknownChildren must not claim structural completeness");
    match &unk_err {
        ShardAdmissionError::UnknownChildren {
            at,
            report,
            telemetry,
            ..
        } => {
            assert_eq!(at, &unk_cid);
            assert!(report.inventory.is_complete());
            assert!(!report.is_structurally_complete());
            assert_eq!(
                unk_err.fault_attribution(),
                ShardVerificationFault::PolicyGap
            );
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected UnknownChildren, got {other:?}"),
    }
    assert!(!unk_err.is_quarantined());
    assert!(!block_on_ready(oak.is_shard_quarantined(unk_shard.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_durably_retained(unk_shard.shard_id())).unwrap());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // D. Host-local per-shard acceptance cap decline -> NEVER quarantined,
    //    honest peer unpenalized.
    let cap_src = fixture.fetch_source("honest-cedar");
    let cap_err = block_on_ready(
        oak.admit_shard(
            fixture.s1.shard_id(),
            &cap_src,
            &ShardAdmissionOptions::new()
                .with_acceptance_caps(ShardAcceptanceCaps::unlimited().with_max_total_bytes(4_000)),
        ),
    )
    .expect_err("local acceptance cap must decline S1");
    assert!(matches!(
        cap_err,
        ShardAdmissionError::AcceptanceCapExceeded {
            kind: ShardAcceptanceCapKind::TotalBytes,
            actual: 5_900,
            limit: 4_000,
            ..
        }
    ));
    assert!(!cap_err.is_quarantined());
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s1.shard_id())).unwrap());
    assert!(cap_src.fetched_objects().is_empty());

    // E. Post-CID manifest page DescriptorVersionMismatch -> Publisher fault,
    //    permanently quarantined, honest peer unpenalized!
    let mut bad_ver_page = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    // Header is SHARD_DOMAIN_MAGIC (9) || descriptor_version (1) || record_kind (1)
    bad_ver_page[9] = 0x42; // unfamiliar version != descriptor's 0x81
    let bad_page_cid = Cid::from_draft_sha256(&bad_ver_page);
    let bad_ver_desc = ShardDescriptor::new_with_policy(
        ShardDescriptorVersion::DRAFT_V1,
        bad_page_cid.clone(),
        vec![fixture.n2.cid().clone()],
        vec![],
        ShardTotals {
            total_objects: 3,
            total_bytes: 4_400,
        },
        &bounds,
        policy,
    )
    .unwrap();
    let bad_ver_desc_bytes = encode_shard_descriptor(&bad_ver_desc, &bounds, policy).unwrap();
    let bad_ver_shard_id = ShardId::from_draft_sha256(&bad_ver_desc_bytes);

    let mut bad_ver_src = RecordingFetchSource::new(peer("honest-cedar"));
    bad_ver_src
        .descriptors
        .insert(bad_ver_shard_id.clone(), Bytes::from(bad_ver_desc_bytes));
    bad_ver_src
        .manifest_pages
        .insert(bad_page_cid, Bytes::from(bad_ver_page));

    let bad_ver_err = block_on_ready(oak.admit_shard(
        &bad_ver_shard_id,
        &bad_ver_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("manifest page version mismatch must quarantine as publisher fault");
    assert!(bad_ver_err.is_quarantined());
    assert_eq!(
        bad_ver_err.fault_attribution(),
        ShardVerificationFault::Publisher
    );
    assert!(bad_ver_err.telemetry().unwrap().penalized_peers.is_empty());
}

#[test]
fn quarantine_at_full_capacity_preserves_budget_and_policy_gap_never_quarantines() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Host at 0 bytes free budget (100% pinned!) still enforces in-memory
    //    quarantine on a publisher fault without breaching budget or evicting pins.
    let pinned_leaf = encode_exact_len_object(&[], 500, 0x55);
    let exact_full = 500 + collective_storage::pin_record_bytes(pinned_leaf.cid());
    let full_store = Arc::new(MemoryLocalStore::new(exact_full));
    block_on_ready(full_store.put_object(pinned_leaf.cid(), Arc::from(pinned_leaf.raw_bytes())))
        .unwrap();
    block_on_ready(full_store.pin_object(pinned_leaf.cid())).unwrap();
    block_on_ready(full_store.flush()).unwrap();

    let full_host = make_host(
        "full",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&full_store),
    );

    // Malformed post-CID descriptor bytes (wrong record kind: leaf page as descriptor).
    let leaf_raw = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    let bogus_shard_id = ShardId::from_draft_sha256(&leaf_raw);
    let mut bogus_src = RecordingFetchSource::new(peer("honest-cedar"));
    bogus_src
        .descriptors
        .insert(bogus_shard_id.clone(), Bytes::from(leaf_raw));

    let err = block_on_ready(full_host.admit_shard(
        &bogus_shard_id,
        &bogus_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("wrong record kind descriptor must fail as publisher fault");

    match &err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            quarantine_persist_error,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::UnexpectedRecordKind {
                    actual: ShardRecordKind::ManifestLeafPage,
                    ..
                })
            ));
            assert!(*quarantined);
            assert!(!*quarantine_persisted);
            assert!(matches!(
                quarantine_persist_error.as_deref(),
                Some(LocalStoreError::CapacityExceeded { .. })
            ));
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected quarantined Verification error, got {other:?}"),
    }
    // Budget was NEVER breached and pinned object was NEVER evicted, yet
    // in-memory quarantine still blocks immediate re-admission!
    assert!(full_store.usage_snapshot().is_within_budget());
    assert!(block_on_ready(full_store.is_pinned(pinned_leaf.cid())).unwrap());
    assert!(block_on_ready(full_host.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert!(
        block_on_ready(full_store.get_metadata(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );

    // B. Non-entry unverifiable CID (foreign hash algorithm) -> PolicyGap,
    //    never quarantined, never claimed durably retained!
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x44),
        &[7u8; 32],
    )
    .unwrap();
    let foreign_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(&foreign_cid, 256)],
        [fixture.d.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let store_pol = Arc::new(MemoryLocalStore::unlimited());
    let host_pol = make_host(
        "pol",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_pol),
    );
    let mut pol_src = RecordingFetchSource::new(peer("honest-cedar"));
    pol_src.add_built_shard(&foreign_shard);
    let pol_err = block_on_ready(host_pol.admit_shard(
        foreign_shard.shard_id(),
        &pol_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("unverifiable non-entry owned CID must stop admission");
    assert!(matches!(
        pol_err,
        ShardAdmissionError::UnverifiableOwnedObjects { ref cids, .. }
            if cids == &vec![foreign_cid]
    ));
    assert_eq!(
        pol_err.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!pol_err.is_quarantined());
    assert!(!block_on_ready(host_pol.is_shard_quarantined(foreign_shard.shard_id())).unwrap());

    // C. DurableOnly host rejects draft ShardId immediately as PolicyGap without
    //    dialing peers or quarantining.
    let durable_cfg = HostConfig::new(peer("durable-host")).with_policy(FormatPolicy::DurableOnly);
    let durable_rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::for_host_bytes(7, b"dur"));
    let durable_host = Host::new(
        durable_cfg,
        HostCapabilities::new(
            clock as Arc<dyn Clock>,
            durable_rng,
            TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>),
            transport as Arc<dyn PeerTransport>,
            Arc::new(store_pol),
        ),
    );
    let dur_err = block_on_ready(durable_host.admit_shard(
        fixture.s1.shard_id(),
        &fixture.fetch_source("cedar"),
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("DurableOnly must reject draft ShardId");
    assert_eq!(
        dur_err.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!dur_err.is_quarantined());
}
