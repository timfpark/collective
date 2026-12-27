use std::collections::BTreeSet;

use collective_host::{
    OP_GET_OBJECT, OP_GET_SHARD_OBJECTS, ShardAdmissionOutcome, encode_shard_object_stream_frame,
};
use collective_object::{Cid, ShardError};
use collective_runtime::{CancellationToken, TaskHandle};
use collective_sim::{LinkProfile, SimFaultAction};
use collective_storage::LocalStoreError;

use super::*;

#[test]
fn successful_failover_does_not_hide_corrupt_bytes() {
    let fixture = Arc::new(Fixture::build().unwrap());
    let link = Link {
        config: SimHostConfig::new(STORAGE_BYTES),
        transport: TransportKind::Sim,
    };
    for (arm, op) in [
        (Arm::Point, OP_GET_OBJECT),
        (Arm::Stream, OP_GET_SHARD_OBJECTS),
        (Arm::Pipeline, OP_GET_SHARD_OBJECTS),
    ] {
        let mut sim = Simulator::with_seed(1000);
        sim.inject_next_fault(
            Some(READER),
            Some(PROVIDERS[0]),
            Some(op),
            SimFaultAction::bit_flip(128, 1),
        );
        let error = run(&mut sim, &link, &fixture, arm, &[]).unwrap_err();
        assert!(error.to_string().contains("peer fault"), "{error}");
    }
}

type Admission = TaskHandle<Result<ShardAdmissionOutcome, ShardAdmissionError>>;

struct Trial {
    sim: Simulator,
    fixture: Arc<Fixture>,
    providers: [HostContext; 2],
    _hosts: Vec<Host>,
    ctx: HostContext,
    reader: Arc<Host>,
}

impl Trial {
    fn new() -> Self {
        let mut sim = Simulator::with_seed(1000);
        let fixture = Arc::new(Fixture::build().unwrap());
        let mut network = LinkProfile::home_broadband();
        network.uplink_bps = UPLINK_BPS;
        let link = Link {
            config: SimHostConfig::new(STORAGE_BYTES)
                .with_network_profile(NetworkProfile::Direct(network))
                .with_max_concurrent_inbound(1),
            transport: TransportKind::Sim,
        };
        let Participants {
            providers,
            hosts,
            ctx,
            reader,
        } = prepare_hosts(&mut sim, &link, &fixture, Arm::Pipeline).unwrap();
        Self {
            sim,
            fixture,
            providers,
            _hosts: hosts,
            ctx,
            reader: Arc::new(reader),
        }
    }

    fn start(&self, cancel: CancellationToken) -> Admission {
        let id = self.fixture.shard.shard_id().clone();
        let reader = self.reader.clone();
        let providers = self.providers.clone();
        let ctx = self.ctx.clone();
        self.sim
            .spawn_scenario(async move {
                let meter = Meter::new(Arm::Pipeline, &ctx, &providers);
                reader
                    .admit_shard_with_cancel(&id, &meter, &OPTIONS, cancel)
                    .await
            })
            .unwrap()
    }

    fn mid_transfer(&mut self, cancel: CancellationToken) -> Admission {
        let task = self.start(cancel);
        self.sim.run_for(DurationNs::from_millis(850)).unwrap();
        assert_eq!(self.sim.active_transfer_count(), 2);
        assert_eq!(self.ctx.outbound_available_permits(), Some(0));
        assert!(
            self.providers
                .iter()
                .all(|p| p.inbound_available_permits() == Some(0))
        );
        assert_eq!(self.ctx.store().durable_object_cids(), self.fixture.local);
        assert_eq!(
            self.ctx.store().live_object_cids().len(),
            self.fixture.local.len() + 2
        );
        task
    }

    fn check_idle(&self) {
        assert_eq!(self.sim.active_transfer_count(), 0);
        assert_eq!(self.reader.active_shard_reserved_bytes(), 0);
        assert_eq!(self.ctx.outbound_available_permits(), Some(2));
        assert!(
            self.providers
                .iter()
                .all(|p| p.inbound_available_permits() == Some(1))
        );
    }
}

#[test]
fn only_the_offending_stream_is_penalized_even_for_a_siblings_pending_cid() {
    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        Corrupt,
        Outside,
        Sibling,
        Duplicate,
        Malformed,
    }
    use Fault::*;

    for fault in [Corrupt, Outside, Sibling, Duplicate, Malformed] {
        let mut trial = Trial::new();
        let fixture = &trial.fixture;
        let provider = &trial.providers[0];
        let response = |cid: &Cid| {
            let raw = provider.store().get_durable_object(cid).unwrap();
            (
                SimFaultAction::ReturnBytes(encode_shard_object_stream_frame(cid, &raw)),
                raw.len() as u64,
            )
        };
        let (action, extra) = match fault {
            Corrupt => (
                SimFaultAction::bit_flip_chunk(1, 128, 1),
                fixture
                    .response_lengths(fixture.missing.first().unwrap(), Arm::Pipeline)
                    .0,
            ),
            Sibling => response(fixture.missing.iter().nth(3).unwrap()),
            Duplicate => response(fixture.local.first().unwrap()),
            Outside => {
                let raw = b"not in this shard";
                (
                    SimFaultAction::ReturnBytes(encode_shard_object_stream_frame(
                        &Cid::from_draft_sha256(raw),
                        raw,
                    )),
                    raw.len() as u64,
                )
            }
            Malformed => (SimFaultAction::ReturnBytes(vec![0; 8].into()), 8),
        };
        let offender = if fault == Corrupt {
            PROVIDERS[1]
        } else {
            PROVIDERS[0]
        };
        trial.sim.inject_next_fault(
            Some(READER),
            Some(offender),
            Some(OP_GET_SHARD_OBJECTS),
            action,
        );
        let task = trial.start(CancellationToken::new());
        let out = trial.sim.block_on(task).unwrap().unwrap().unwrap();
        assert_eq!(
            out.telemetry.penalized_peers,
            BTreeSet::from([offender.to_peer_id()])
        );
        assert_eq!(out.telemetry.peer_faults, 1);
        assert_eq!(
            out.telemetry.cid_integrity_failures,
            u32::from(fault == Corrupt)
        );
        assert_eq!(
            out.telemetry.unsolicited_objects_rejected,
            u32::from(matches!(fault, Sibling | Outside))
        );
        assert_eq!(
            out.telemetry.duplicate_objects_rejected,
            u32::from(fault == Duplicate)
        );
        assert_eq!(out.telemetry.total_retries, 1);
        assert_eq!(
            out.telemetry.object_wire_bytes,
            out.accepted_object_delta_bytes + extra
        );
        assert_eq!(out.accepted_storage_delta_bytes, out.reserved_delta_bytes);
        assert_eq!(out.fetched_missing_objects, fixture.missing);
        assert!(out.flushed && out.structural_report.is_structurally_complete());
        fixture.check_store(trial.ctx.store(), true).unwrap();
        trial.check_idle();
    }
}

#[test]
fn short_corrupt_bodies_fail_cid_verification_not_the_publishers_length_check() {
    let mut trial = Trial::new();
    let bad = b"short";
    for (provider, cid) in PROVIDERS.into_iter().zip(&trial.fixture.missing) {
        trial.sim.inject_next_fault(
            Some(READER),
            Some(provider),
            Some(OP_GET_SHARD_OBJECTS),
            SimFaultAction::ReturnBytes(encode_shard_object_stream_frame(cid, bad)),
        );
    }
    let task = trial.start(CancellationToken::new());
    let err = trial.sim.block_on(task).unwrap().unwrap().unwrap_err();
    let ShardAdmissionError::PeerFetchExhausted {
        last_fetch_error: None,
        last_shard_error: Some(last),
        telemetry,
        ..
    } = err
    else {
        panic!("unexpected admission failure: {err:?}");
    };
    assert!(matches!(*last, ShardError::IntegrityMismatch { .. }));
    assert_eq!(
        telemetry.penalized_peers,
        BTreeSet::from(PROVIDERS.map(HostId::to_peer_id))
    );
    assert_eq!(telemetry.cid_integrity_failures, 2);
    assert_eq!(telemetry.total_retries, 1);
    assert_eq!(telemetry.object_wire_bytes, 2 * bad.len() as u64);
    trial.check_idle();
    trial.fixture.check_store(trial.ctx.store(), false).unwrap();
}

#[test]
fn cancellation_and_shutdown_drop_both_streams_before_rollback() {
    for shutdown in [false, true] {
        let mut trial = Trial::new();
        let before = trial.ctx.store().usage_snapshot();
        let pins = trial.ctx.store().durable_pinned_cids();
        let token = CancellationToken::new();
        let task = trial.mid_transfer(token.clone());
        if shutdown {
            trial.reader.shutdown();
        } else {
            token.cancel();
        }
        let err = trial.sim.block_on(task).unwrap().unwrap().unwrap_err();
        assert!(matches!(err, ShardAdmissionError::Cancelled { .. }));
        trial.check_idle();
        let store = trial.ctx.store();
        // Shutdown can stop the retention walk. Leave unmarked objects for
        // GC in that case, but never flush them or retain the shard.
        assert_eq!(
            store.usage_snapshot().durable_bytes(),
            before.durable_bytes()
        );
        assert_eq!(
            store.usage_snapshot().live_metadata_bytes,
            before.live_metadata_bytes
        );
        assert_eq!(store.durable_pinned_cids(), pins);
        if !shutdown {
            trial.fixture.check_store(store, false).unwrap();
        }
    }
}

#[test]
fn a_dropped_admission_releases_permits_and_resume_rechecks_every_live_object() {
    let mut trial = Trial::new();
    let task = trial.mid_transfer(CancellationToken::new());
    task.abort();
    trial.check_idle();
    let store = trial.ctx.store();
    let mut intact = store.live_object_cids();
    let stale = intact
        .difference(&trial.fixture.local)
        .next()
        .unwrap()
        .clone();
    let missing = trial
        .fixture
        .missing
        .difference(&intact)
        .cloned()
        .collect::<BTreeSet<_>>();
    assert!(store.corrupt_stored_object(&stale));
    intact.remove(&stale);
    assert_eq!(store.durable_object_cids(), trial.fixture.local);

    let task = trial.start(CancellationToken::new());
    let out = trial.sim.block_on(task).unwrap().unwrap().unwrap();
    assert_eq!(out.deduplicated_objects, intact);
    assert_eq!(
        out.repaired_corrupt_objects,
        BTreeSet::from([stale.clone()])
    );
    assert_eq!(out.reserved_repair_object_bytes, 0);
    assert_eq!(out.fetched_missing_objects, missing);
    assert_eq!(
        out.telemetry.object_wire_bytes,
        out.reserved_missing_object_bytes + trial.fixture.response_lengths(&stale, Arm::Pipeline).0
    );
    assert!(out.telemetry.penalized_peers.is_empty());
    trial.fixture.check_store(store, true).unwrap();
}

#[test]
fn bit_rot_between_pulls_invalidates_progress_before_failover() {
    let mut trial = Trial::new();
    let task = trial.mid_transfer(CancellationToken::new());
    let store = trial.ctx.store();
    let live = store.live_object_cids();
    assert!(store.corrupt_stored_object(live.difference(&trial.fixture.local).next().unwrap()));
    trial.sim.depart_host(PROVIDERS[1]).unwrap();
    let err = trial.sim.block_on(task).unwrap().unwrap().unwrap_err();
    assert!(matches!(
        err,
        ShardAdmissionError::LocalStore {
            source: LocalStoreError::CorruptLocalData(_),
            ..
        }
    ));
    assert!(err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(trial.sim.active_transfer_count(), 0);
    assert_eq!(trial.ctx.transport().telemetry().streams_opened, 2);
    trial.fixture.check_store(store, false).unwrap();
}
