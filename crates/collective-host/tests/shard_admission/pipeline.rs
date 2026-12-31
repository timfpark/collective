//! Both provider streams must share the original admission and rollback.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_host::{
    FetchedShardObjectBatch, FetchedShardRecord, Host, SHARD_DESCRIPTORS_NAMESPACE,
    SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE, ShardAdmissionError,
    ShardAdmissionOptions, ShardFetchError, ShardFetchPipeline, ShardFetchRequest,
    ShardFetchSource, ShardIntakeCaps, ShardQuarantineReason,
};
use collective_object::{Cid, FormatPolicy, ShardBounds, ShardFormat, ShardId, build_shard};
use collective_runtime::{BoxFuture, ManualClock};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore, ShardVerificationFault};
use collective_transport::{LoopbackPeerTransport, TransportError};

use super::harness::{
    FlushHookStore, OakCedarFixture, ScriptedFetchSource, ScriptedObjectReply, block_on_ready,
    entry, expected_new_shard_metadata_bytes, make_host, peer,
};

fn reader(store: Arc<impl LocalStore + 'static>) -> Host {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
    make_host("reader", vec![], transport, clock, store)
}

struct Pair<'a>(&'a dyn ShardFetchSource, &'a dyn ShardFetchSource);

impl ShardFetchSource for Pair<'_> {
    fn fetch_descriptor<'a>(
        &'a self,
        id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.0.fetch_descriptor(id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.0.fetch_manifest_page(cid, request)
    }

    fn object_pipeline(&self) -> Option<ShardFetchPipeline<'_>> {
        Some(ShardFetchPipeline::new([
            (peer("north"), self.0),
            (peer("south"), self.1),
        ]))
    }

    fn fetch_objects<'a>(
        &'a self,
        _: &'a [Cid],
        _: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        panic!("unexpected unbound pull")
    }
}

#[test]
fn failed_frames_share_wire_and_retry_limits_but_never_spend_storage() {
    let f = OakCedarFixture::build();
    let bytes = f.s1.descriptor().total_bytes();
    let budget = bytes + expected_new_shard_metadata_bytes(&f.s1);
    let metadata =
        (f.s1.descriptor_bytes().len() + f.s1.manifest().manifest_metadata_bytes()) as u64;
    let wire = metadata + bytes + 73;
    for (limit, per_cid, total) in [(wire, 1, 1), (wire - 1, 1, 1), (wire, 0, 1), (wire, 1, 0)] {
        let store = Arc::new(MemoryLocalStore::new(budget));
        let reader = reader(store.clone());
        let north = ScriptedFetchSource::new(f.fetch_source("north"));
        let south = f.fetch_source("south");
        // The north stream cannot attribute its bad batch to the south stream.
        north
            .object_replies
            .lock()
            .unwrap()
            .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
                Some(peer("south")),
                f.d.cid().clone(),
                vec![0; 73],
            )));
        let caps = ShardIntakeCaps::new()
            .with_max_total_wire_bytes(limit)
            .with_max_retries_per_item(per_cid)
            .with_max_total_retries(total);
        let result = block_on_ready(reader.admit_shard(
            f.s1.shard_id(),
            &Pair(&north, &south),
            &ShardAdmissionOptions::new().with_intake_caps(caps),
        ));
        if let Ok(out) = result {
            assert_eq!((limit, per_cid, total), (wire, 1, 1));
            assert_eq!(
                out.telemetry.penalized_peers,
                BTreeSet::from([peer("north")])
            );
            assert_eq!(out.telemetry.total_retries, 1);
            assert_eq!(out.telemetry.wire_bytes_received, wire);
            assert_eq!(out.reserved_delta_bytes, budget);
            assert_eq!(out.accepted_storage_delta_bytes, budget);
            assert_eq!(store.usage_snapshot().durable_bytes(), budget);
            continue;
        }
        let err = result.unwrap_err();
        if limit < wire {
            assert!(
                matches!(err, ShardAdmissionError::WireIntakeBudgetExceeded {received_bytes, ..} if received_bytes == wire)
            );
        } else {
            assert!(per_cid == 0 || total == 0);
            assert!(matches!(
                err,
                ShardAdmissionError::PeerFetchExhausted { .. }
            ));
            assert_eq!(err.telemetry().unwrap().total_retries, 0);
            assert!(south.fetched_objects().is_empty());
        }
        assert_eq!(store.usage_snapshot().live_bytes(), 0);
        assert!(!block_on_ready(reader.is_shard_quarantined(f.s1.shard_id())).unwrap());
    }
}

#[test]
fn a_second_provider_failure_cannot_reset_the_shared_retry_count() {
    let f = OakCedarFixture::build();
    let north = ScriptedFetchSource::new(f.fetch_source("north"));
    let south = ScriptedFetchSource::new(f.fetch_source("south"));
    for (source, other) in [(&north, "south"), (&south, "north")] {
        source
            .object_replies
            .lock()
            .unwrap()
            .push_back(ScriptedObjectReply::Err(
                ShardFetchError::from_peer(peer(other), TransportError::Unreachable)
                    .with_received_bytes(29),
            ));
    }
    let opts = ShardAdmissionOptions::new()
        .with_intake_caps(ShardIntakeCaps::new().with_max_total_retries(1));
    let err = block_on_ready(reader(Arc::new(MemoryLocalStore::unlimited())).admit_shard(
        f.s1.shard_id(),
        &Pair(&north, &south),
        &opts,
    ))
    .unwrap_err();
    let ShardAdmissionError::PeerFetchExhausted {
        last_fetch_error: Some(last),
        telemetry,
        ..
    } = err
    else {
        panic!("unexpected admission failure: {err:?}");
    };
    assert_eq!(last.peer, Some(peer("south")));
    assert_eq!(telemetry.total_retries, 1);
    assert_eq!(telemetry.object_wire_bytes, 58);
    assert!(telemetry.penalized_peers.is_empty());
}

#[test]
fn verified_length_lie_and_omitted_link_quarantine_the_publisher_only() {
    let f = OakCedarFixture::build();
    for lie in [true, false] {
        let mut entries = vec![
            entry(f.n2.cid(), 400),
            entry(f.l3.cid(), if lie { 50 } else { 3000 }),
        ];
        if lie {
            entries.push(entry(f.d.cid(), 1000));
        }
        let shard = build_shard(
            ShardFormat::DRAFT_V1,
            entries,
            [f.n2.cid().clone()],
            [],
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap();
        let store = Arc::new(MemoryLocalStore::new(
            shard.descriptor().total_bytes() + expected_new_shard_metadata_bytes(&shard),
        ));
        let reader = reader(store.clone());
        let mut north = f.fetch_source("north");
        north.add_built_shard(&shard);
        let south = f.fetch_source("south");
        let err = block_on_ready(reader.admit_shard(
            shard.shard_id(),
            &Pair(&north, &south),
            &ShardAdmissionOptions::new(),
        ))
        .unwrap_err();
        assert_eq!(err.fault_attribution(), ShardVerificationFault::Publisher);
        assert!(err.is_quarantined());
        let record = block_on_ready(reader.shard_quarantine_record(shard.shard_id()))
            .unwrap()
            .unwrap();
        assert_eq!(
            record.reason,
            if lie {
                ShardQuarantineReason::EntryByteLengthMismatch
            } else {
                ShardQuarantineReason::OmittedChild
            }
        );
        assert_eq!(err.telemetry().unwrap().peer_faults, 0);
        assert!(store.live_object_cids().is_empty());
        assert!(!block_on_ready(reader.is_shard_durably_retained(shard.shard_id())).unwrap());
    }
}

#[test]
fn failed_pipeline_flush_rolls_back_the_complete_inventory_before_retry() {
    let f = OakCedarFixture::build();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let hooked = Arc::new(FlushHookStore::new(store.clone()));
    let reader = reader(hooked.clone());
    let shard = f.s1.clone();
    hooked.set_flush_hook(move |store| {
        assert_eq!(store.live_object_cids().len(), 5);
        assert!(store.durable_object_cids().is_empty());
        for namespace in [
            SHARD_DESCRIPTORS_NAMESPACE,
            SHARD_MANIFEST_PAGES_NAMESPACE,
            SHARD_RETENTION_NAMESPACE,
        ] {
            assert!(
                !block_on_ready(store.list_metadata_keys(&namespace))
                    .unwrap()
                    .is_empty()
            );
        }
        assert_eq!(
            store.usage_snapshot().live_metadata_bytes,
            expected_new_shard_metadata_bytes(&shard)
        );
        Err(LocalStoreError::Io("injected flush failure".into()))
    });
    let north = f.fetch_source("north");
    let south = f.fetch_source("south");
    let source = Pair(&north, &south);
    let opts = ShardAdmissionOptions::new();
    let id = f.s1.shard_id();
    let err = block_on_ready(reader.admit_shard(id, &source, &opts)).unwrap_err();
    assert!(matches!(
        err,
        ShardAdmissionError::LocalStore {
            source: LocalStoreError::Io(_),
            ..
        }
    ));
    assert!(!north.fetched_objects().is_empty() && !south.fetched_objects().is_empty());
    assert_eq!(store.usage_snapshot().live_bytes(), 0);
    assert!(!block_on_ready(reader.is_shard_durably_retained(id)).unwrap());
    hooked.set_flush_hook(|_| Ok(()));
    let out = block_on_ready(reader.admit_shard(id, &source, &opts)).unwrap();
    assert!(out.flushed && out.structural_report.is_structurally_complete());
    assert!(block_on_ready(reader.is_shard_durably_retained(id)).unwrap());
}
