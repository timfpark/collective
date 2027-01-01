use std::sync::Arc;

use collective_host::OP_LIST_ROOTS;
use collective_runtime::DurationNs;
use collective_sim::{HostConfig, LinkProfile, SimFaultAction, UploadSpan};
use collective_storage::{LocalStore, pin_record_bytes};
use collective_transport::{Bytes, CallOptions, PeerTransport, TransportError};

use super::*;
use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::runner::{Experiment, run_scenario, run_single_seed_inner};
use crate::scorecard::ScorecardReport;

const SECOND: u64 = 1_000_000_000;
const HOME: HostId = HostId(0);
const READER: HostId = HostId(1);

fn at(seconds: u64) -> InstantNs {
    InstantNs::from_nanos(seconds * SECOND)
}

fn fixture() -> (Simulator, Stage2Observer) {
    let manifest = ScenarioManifest::parse_str(
        r#"{
        "schema_version":1,"name":"load",
        "windows":{"measurement_ms":120000},
        "hosts":{"count":2,"storage_budget_bytes":1024},
        "hostile_peers":{"count":1,"behavior":"silent_drop"},
        "dag":{"depth":0,"leaf_bytes":4},"replication":{"enabled":false}
    }"#,
    )
    .unwrap();
    let profile = LinkProfileConfig::parse_str(
        r#"{
        "schema_version":1,"name":"direct","transport_mode":"direct",
        "default_link":{"preset":"ideal"}
    }"#,
    )
    .unwrap();
    let mut sim = Simulator::with_seed(471);
    let mut stores = BTreeMap::new();
    let mut transports = BTreeMap::new();
    for (budget, bps) in [(1024, 80), (0, 160)] {
        let ctx = sim
            .add_host(HostConfig::new(budget).with_link_profile(LinkProfile::new(
                0,
                bps,
                DurationNs::ZERO,
            )))
            .unwrap();
        stores.insert(ctx.host_id(), ctx.store().clone());
        transports.insert(ctx.host_id(), ctx.transport().clone());
    }
    sim.add_host(HostConfig::new(1024)).unwrap();
    let store = stores[&HOME].clone();
    sim.block_on(async move {
        let cid = Cid::from_draft_sha256(b"kept");
        store
            .put_object(&cid, Arc::from(&b"kept"[..]))
            .await
            .unwrap();
        store.pin_object(&cid).await.unwrap();
        store.flush().await.unwrap();
    })
    .unwrap();
    let observer = Stage2Observer::new(stores, transports, false, 1, 0);
    observer.record_initial_pins();
    observer
        .observe_fairness(&sim, &manifest, &profile, &BTreeSet::from([0, 1]))
        .unwrap();
    observer.snapshot_at_warm(0);
    observer.begin_fairness_window(&mut sim).unwrap();
    (sim, observer)
}

fn finish(sim: &mut Simulator, observer: &Stage2Observer) -> SeedStage2Telemetry {
    sim.run_until(at(120)).unwrap();
    observer
        .finish(0, 120 * SECOND, BTreeMap::new(), BTreeMap::new())
        .unwrap()
}

#[test]
fn wake_and_departure_at_warmup_leave_zero_online_time_and_identical_stage2_bytes() {
    let scenario = LoadedScenario {
        manifest: ScenarioManifest::parse_str(
            r#"{
            "schema_version":1,"name":"warm-boundary",
            "windows":{"warmup_ms":1000,"measurement_ms":60000},
            "hosts":{"count":3,"storage_budget_bytes":65536},
            "dag":{"depth":1,"leaf_bytes":64,"fan_out":2,"initial_replica_hosts":[1]},
            "replication":{"k_target":2,"reconcile_interval_ms":5000,"initial_jitter_max_ms":100},
            "sleep_outages":[{"hosts":[1],"sleep_at_ms":500,"duration_ms":500}],
            "departures":[{"hosts":[1],"at_ms":1000,"repair_horizon_ms":10000}]
        }"#,
        )
        .unwrap(),
        sha256: "0".repeat(64),
    };
    let profile = LoadedLinkProfile {
        config: LinkProfileConfig::parse_str(
            r#"{
            "schema_version":1,"name":"direct","transport_mode":"direct",
            "default_link":{"preset":"home_broadband"}
        }"#,
        )
        .unwrap(),
        sha256: "1".repeat(64),
    };
    let control = run_scenario(&scenario, &profile, &[471], None).unwrap();
    let mut report = None;
    let mut weak = None;
    let observed = run_single_seed_inner(
        &scenario.manifest,
        &profile.config,
        471,
        Some(&mut weak),
        Some(Experiment::Fairness(&mut report)),
        false,
    )
    .unwrap();
    assert!(weak.unwrap().upgrade().is_none());
    let report = report.unwrap();
    let departed = &report.hosts[&HostId(1)];
    assert!(departed.activity.online.is_empty());
    assert_eq!(departed.measured.online_ns, 0);
    assert!(departed.activity.peak_durable_bytes > 0);
    assert!(report.sender_bytes > 0);
    assert_eq!(observed, control.seed_results[0]);
    let measured = ScorecardReport::from_seed_results(control.provenance.clone(), vec![observed]);
    assert_eq!(
        measured.to_canonical_json().unwrap(),
        control.to_canonical_json().unwrap()
    );
}

#[test]
fn off_grid_minute_counts_the_whole_burst_and_only_online_capacity() {
    let (mut sim, observer) = fixture();
    sim.run_until(at(20)).unwrap();
    sim.sleep_host(HOME).unwrap();
    sim.run_until(at(50)).unwrap();
    sim.wake_host(HOME).unwrap();

    // At 20 B/s the first control request times out after 10 B. The retry
    // takes 55..56 s; the 10 B/s reply straddles the minute at 56..64 s.
    let request = |sim: &mut Simulator, timeout| {
        let transport = sim.host_transport(READER).unwrap();
        sim.block_on(async move {
            transport
                .request(
                    &HOME.to_peer_id(),
                    OP_LIST_ROOTS,
                    Bytes::from(vec![0; 20]),
                    CallOptions::default().with_timeout(timeout),
                )
                .await
        })
        .unwrap()
    };
    sim.inject_next_fault(None, None, None, SimFaultAction::SilentDrop);
    assert_eq!(
        request(&mut sim, DurationNs::from_millis(500)),
        Err(TransportError::TimedOut)
    );
    sim.run_until(at(55)).unwrap();
    sim.inject_next_fault(
        None,
        None,
        None,
        SimFaultAction::ReturnBytes(Bytes::from(vec![1; 80])),
    );
    assert_eq!(
        request(&mut sim, DurationNs::from_secs(15)).unwrap().len(),
        80
    );
    assert_eq!(sim.now(), at(64));

    let store = sim.host_store(HOME).unwrap();
    sim.block_on(async move {
        store
            .put_object(
                &Cid::from_draft_sha256(b"pending"),
                Arc::from(&b"pending"[..]),
            )
            .await
            .unwrap();
    })
    .unwrap();
    sim.run_until(at(70)).unwrap();
    sim.crash_host(HOME).unwrap();
    sim.run_until(at(80)).unwrap();
    sim.restart_host(HOME).unwrap();
    sim.run_until(at(85)).unwrap();
    sim.graceful_restart_host(HOME).unwrap();
    sim.run_until(at(90)).unwrap();
    sim.sleep_host(HOME).unwrap();
    observer.record_pre_departure_safety_check(HOME);
    sim.depart_host(HOME).unwrap();
    let stage = finish(&mut sim, &observer);
    let report = observer.take_fairness_report(&mut sim, &stage).unwrap();
    assert_eq!((report.sender_bytes, report.received_bytes), (110, 100));
    let reader = &report.hosts[&READER];
    assert_eq!(
        (reader.measured.egress_bytes, reader.ingress_bytes),
        (30, 80)
    );
    assert_eq!(reader.measured.online_ns, 120 * SECOND);
    assert_eq!(reader.measured.capacity_bps_ns, Some(19_200_000_000_000));
    assert_eq!(reader.eligible_online_ns(), 0);
    let home = &report.hosts[&HOME];
    assert_eq!(home.eligible_online_ns(), 50 * SECOND);
    assert_eq!(
        home.activity.online,
        [at(0)..at(20), at(50)..at(70), at(80)..at(90)]
    );
    let minute =
        |s| Window::measure(&home.activity, home.slot.uplink_bps, at(s), at(s + 60)).unwrap();
    assert_eq!(minute(0).egress_bytes, 40);
    assert_eq!(minute(60).egress_bytes, 40);
    assert_eq!(minute(29).online_ns, 29 * SECOND);
    assert_eq!(
        minute(30),
        Window {
            online_ns: 30 * SECOND,
            egress_bytes: 80,
            capacity_bps_ns: Some(2_400_000_000_000),
        }
    );
    let kept = 4 + pin_record_bytes(&Cid::from_draft_sha256(b"kept"));
    assert_eq!(home.activity.peak_durable_bytes, kept);
    assert_eq!(home.activity.peak_live_bytes, kept + 7);
    assert_eq!((home.pinned_count, home.pinned_evictions), (1, 0));
    assert!(home.end_state.is_departed());
    assert!(!report.hosts[&HostId(2)].slot.honest);
    assert_eq!(report.hosts[&HostId(2)].measured.egress_bytes, 0);
    assert!(sim.take_host_activity(HOME).is_none());
}

#[test]
fn cuts_keep_fractional_progress_and_assign_instantaneous_sends_once() {
    let mut activity = HostActivity {
        start: at(1),
        end: at(121),
        online: vec![at(1)..at(121)],
        uploads: vec![UploadSpan {
            start: at(0),
            bytes: 3,
        }],
        peak_live_bytes: 0,
        peak_durable_bytes: 0,
        truncated: false,
    };
    // At 12 bit/s one byte has already been charged at warmup, three at 2s.
    assert_eq!(
        Window::measure(&activity, 12, at(1), at(2))
            .unwrap()
            .egress_bytes,
        2
    );
    assert!(Window::measure(&activity, 12, at(0), at(2)).is_err());
    activity.uploads = vec![
        UploadSpan {
            start: at(1),
            bytes: 2,
        },
        UploadSpan {
            start: at(61),
            bytes: 3,
        },
        UploadSpan {
            start: at(121),
            bytes: 4,
        },
    ];
    let first = Window::measure(&activity, 0, at(1), at(61)).unwrap();
    let second = Window::measure(&activity, 0, at(61), at(121)).unwrap();
    assert_eq!((first.egress_bytes, second.egress_bytes), (2, 7));
    assert_eq!(first.capacity_bps_ns, None);
}

#[test]
fn missing_truncated_or_unreconciled_observations_are_not_zero_load() {
    let reject = |mut sim: Simulator, observer: Stage2Observer, stage, reason: &str| {
        let Err(err) = observer.take_fairness_report(&mut sim, &stage) else {
            panic!("accepted invalid observation: {reason}");
        };
        assert!(err.message.contains(reason), "{err}");
        for id in sim.host_ids() {
            assert!(sim.take_host_activity(id).is_none());
        }
    };
    let (mut sim, observer) = fixture();
    sim.take_host_activity(READER).unwrap();
    let stage = finish(&mut sim, &observer);
    reject(sim, observer, stage, "missing activity");

    let (mut sim, observer) = fixture();
    sim.begin_host_activity(HOME, 1).unwrap();
    sim.run_until(at(1)).unwrap();
    sim.sleep_host(HOME).unwrap();
    sim.run_until(at(2)).unwrap();
    sim.wake_host(HOME).unwrap();
    let stage = finish(&mut sim, &observer);
    reject(sim, observer, stage, "truncated activity");

    let (mut sim, observer) = fixture();
    sim.depart_host(HOME).unwrap(); // missing pre-erasure pin check
    let stage = finish(&mut sim, &observer);
    reject(sim, observer, stage, "missing pin observation");

    let (mut sim, observer) = fixture();
    let mut stage = finish(&mut sim, &observer);
    stage
        .per_host_window_wire
        .get_mut(&0)
        .unwrap()
        .split
        .control_tx_bytes += 1;
    reject(sim, observer, stage, "wire mismatch");
}
