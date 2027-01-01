use super::*;
use crate::config::{LinkProfileConfig, ScenarioManifest};
use crate::runner::{Experiment, run_single_seed, run_single_seed_inner};
use crate::stage2::{replicas, storage};
use score::Score;

const MS: u64 = 1_000_000;

struct Run {
    result: SeedRunResult,
    ledger: Ledger,
    work: Work,
    score: Score,
    replicas: replicas::Report,
    storage: storage::Report,
}

/// Each running peer costs one 10 ms round trip, including negative
/// probes. A missing or sleeping peer fails preflight immediately.
fn run(hosts: usize, k: usize, dag: &str, replication: &str, lifecycle: &str) -> Run {
    let manifest = ScenarioManifest::parse_str(&format!(
        r#"{{
        "schema_version":1, "name":"repair",
        "windows":{{"warmup_ms":70, "measurement_ms":500}},
        "hosts":{{"count":{hosts}, "storage_budget_bytes":65536,
                 "peer_order":"configured", "hostile_peer_placement":"first",
                 "cache_policy":"disabled"}},
        "dag":{{"leaf_bytes":512, {dag}}},
        "replication":{{"k_target":{k}, "reconcile_interval_ms":100, "initial_jitter_max_ms":0,
                       "wake_jitter_max_ms":0, "announce_initial_roots":false {replication}}}
        {lifecycle}
    }}"#
    ))
    .unwrap();
    let profile = LinkProfileConfig::parse_str(
        r#"{
        "schema_version":1, "name":"direct", "transport_mode":"direct",
        "default_link":{"preset":"ideal", "base_rtt_ms":10}
    }"#,
    )
    .unwrap();
    let probe = Probe::for_repairs();
    let mut replicas = replicas::Report::default();
    let mut storage = storage::Report::default();
    let result = run_single_seed_inner(
        &manifest,
        &profile,
        452,
        None,
        Some(Experiment::Repairs {
            traffic: &probe,
            replicas: &mut replicas,
            storage: &mut storage,
        }),
        false,
    )
    .unwrap();
    assert!(result.safety.all_passed());
    assert_eq!(result, run_single_seed(&manifest, &profile, 452).unwrap());
    let ledger = std::mem::take(&mut *probe.ledger());
    let work = Work::checked(&ledger, &result).unwrap();
    let score = Score::checked(&result, &ledger, &work, &replicas, &storage).unwrap();
    Run {
        result,
        ledger,
        work,
        score,
        replicas,
        storage,
    }
}

#[test]
fn two_repairers_compete_for_one_slot_and_pay_once_per_call_and_residence() {
    let mut r = run(
        5,
        3,
        r#""depth":0, "initial_replica_hosts":[1,2]"#,
        "",
        r#","departures":[{"at_ms":120, "hosts":[1], "repair_horizon_ms":400}]"#,
    );
    let pulls = &r.work.pulls;
    assert_eq!(pulls.len(), 2);
    assert_ne!(pulls[0].host, pulls[1].host);
    assert_eq!(pulls[0].decision.0, pulls[1].decision.0);
    let rows = &r.score.rows;
    assert_eq!(r.score.opportunities[0].status(), "delayed");
    assert!(
        rows.iter()
            .all(|row| row.class == "true_deficit" && row.overlap)
    );
    assert_eq!(rows[1].overlap_with, Some(0));
    assert_eq!(rows.iter().filter(|row| row.excess).count(), 1);
    let extra = rows.iter().position(|row| row.excess).unwrap();
    let row = &rows[extra];
    let pull = &pulls[extra];
    assert!(row.redundant);
    assert_eq!(row.wasted, r.work.bills[pull.transfers[0].id]);
    assert!(row.cost.whole().control_total_bytes() > 0);
    let ns = r.result.stage2.storage_timeline.t_end_ns - row.flush.unwrap().0;
    let bytes = r.replicas.sizes[&pull.cid];
    assert_eq!(row.surplus[1], u128::from(ns) * u128::from(bytes));
    assert_eq!(row.surplus[1], r.score.exposure[1].surplus);

    let id = pull.transfers[0].id;
    let saved = std::mem::take(&mut r.work.bills[id]);
    assert!(Score::checked(&r.result, &r.ledger, &r.work, &r.replicas, &r.storage).is_err());
    r.work.bills[id] = saved;
    r.replicas.changes.retain(|(_, h, _), _| *h != pull.host);
    assert!(Score::checked(&r.result, &r.ledger, &r.work, &r.replicas, &r.storage).is_err());
}

#[test]
fn concurrent_pulls_for_two_empty_slots_are_not_duplicate_repairs() {
    let r = run(3, 3, r#""depth":0"#, "", "");
    assert_eq!(r.work.pulls.len(), 2);
    assert!(r.work.pulls[1].decision < r.score.rows[0].flush.unwrap());
    assert!(r.score.rows.iter().all(|row| !row.overlap && !row.excess));
}

#[test]
fn identical_observations_choose_identical_repairs_before_a_hidden_holder_returns() {
    let simulate = |event| run(3, 2, r#""depth":0,"initial_replica_hosts":[1]"#, "", event);
    let slept = simulate(r#","sleep_outages":[{"sleep_at_ms":70,"hosts":[1],"duration_ms":170}]"#);
    let lost = simulate(r#","departures":[{"at_ms":70,"hosts":[1],"repair_horizon_ms":30}]"#);
    let local = |r: &Run| {
        let calls: Vec<_> = r
            .ledger
            .attempts
            .iter()
            .filter(|a| a.caller == HostId(2) && a.start_ns < 240 * MS)
            .map(|a| (a.start_ns, a.end_ns, a.op.clone(), a.outcome))
            .collect();
        let actions: Vec<_> = r
            .work
            .pulls
            .iter()
            .filter(|p| p.decision.0 < 240 * MS)
            .map(|p| {
                (
                    p.decision.0,
                    p.host,
                    p.cid.clone(),
                    p.observed
                        .as_ref()
                        .map(|o| (o.start_ns, o.at_ns, o.present, o.complete)),
                    p.intent,
                    p.calls().map(|c| c.peer).collect::<Vec<_>>(),
                )
            })
            .collect();
        (calls, actions)
    };
    assert_eq!(local(&slept), local(&lost));
    let unreachable_after_wake = |r: &Run| {
        r.ledger.attempts.iter().any(|a| {
            a.caller == HostId(2)
                && a.start_ns >= 240 * MS
                && a.outcome == Outcome::Error(collective_transport::TransportError::Unreachable)
        })
    };
    assert!(unreachable_after_wake(&lost) && !unreachable_after_wake(&slept));
    assert_eq!(slept.work.pulls.len(), 1);
    let p = &slept.work.pulls[0];
    assert_eq!(p.observed.as_ref().unwrap().present, 1);
    assert!(p.decision.0 < 240 * MS);
    let apparent = &slept.score.rows[0];
    assert_eq!(apparent.class, "apparent_deficit");
    assert_eq!(apparent.copies, 2);
    assert_eq!(apparent.unseen["sleeping"], 1);
    assert!(apparent.last_path && apparent.excess);
    assert_eq!(apparent.returns, [(HostId(1), 240 * MS)]);
    assert_eq!(apparent.wasted, Bill::default());
    assert!(slept.score.opportunities.is_empty());

    let actual = &lost.score.rows[0];
    assert_eq!(actual.class, "true_deficit");
    assert_eq!(actual.copies, 1);
    assert!(actual.returns.is_empty() && !actual.excess);
    let gap = &lost.score.opportunities[actual.opportunity.unwrap()];
    assert_eq!(gap.start.0, 70 * MS);
    assert_eq!(gap.deadline, Some(100 * MS));
    assert_eq!(gap.status(), "missed");
    assert!(gap.first_start_ns.unwrap() > gap.deadline.unwrap());
    assert_eq!(gap.restored, actual.flush);
    assert!(!lost.result.stage2.departures[0].recovery_completed);
}

#[test]
fn corrupt_reply_is_rejected_before_retrying_an_honest_source() {
    let r = run(
        3,
        3,
        r#""depth":0"#,
        r#", "participating_hosts":[0,1]"#,
        r#","hostile_peers":[{"count":1,"behavior":"corrupt_bytes"}]"#,
    );
    let p = &r.work.pulls[0];
    let row = &r.score.rows[0];
    assert_eq!(p.transfers.len(), 2);
    let bad = p.transfers[0].id;
    let good = p.transfers[1].id;
    assert_eq!(r.ledger.attempts[bad].outcome, Outcome::IntegrityMismatch);
    assert_eq!(
        p.verified.unwrap().0,
        r.ledger.attempts[good].end_ns.unwrap()
    );
    assert_eq!(row.corrupt, 1);
    assert_eq!(row.wasted, r.work.bills[bad]);
    assert!(row.wasted.whole().payload_rx_bytes > 0);
    assert!(row.flush.unwrap() > p.staged.unwrap());
}

#[test]
fn unsolicited_disk_corruption_is_an_in_place_repair_not_a_missing_peer() {
    use std::sync::Arc;

    use collective_host::{
        DagNode, Host, HostCapabilities, HostConfig, HostPeerHandler, ReplicationConfig,
        encode_dag_node_object,
    };
    use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};
    use collective_sim::{HostConfig as Disk, Simulator};

    let mut sim = Simulator::with_seed(452);
    let source = sim.add_host(Disk::new(65536)).unwrap();
    let target = sim.add_host(Disk::new(65536)).unwrap();
    assert!(source.register_handler(Arc::new(HostPeerHandler::new(source.store_arc()))));
    let (cid, bytes) = encode_dag_node_object(
        &DagNode::leaf(vec![5; 512]),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap()
    .into_parts();
    let stores = [source.store().clone(), target.store().clone()];
    let objects = [(cid.clone(), Arc::from(bytes))];
    sim.block_on(async move {
        for store in stores {
            crate::runner::seed_store_objects(&store, &objects, &[])
                .await
                .unwrap();
        }
    })
    .unwrap();
    let probe = Probe::for_repairs();
    let transport = crate::runner::AttemptScopedTransport::new(target.transport().clone())
        .with_monitor(probe.monitor(sim.clock(), true));
    let mut host = Host::new(
        HostConfig::new(target.peer_id().clone())
            .with_known_peers([source.peer_id().clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_tracked_roots([cid.clone()]),
            ),
        HostCapabilities::new(
            target.clock_arc(),
            target.rng_source_arc(),
            target.tasks().child_group(),
            Arc::new(transport),
            target.store_arc(),
        ),
    );
    assert!(
        host.observe_replication(
            probe
                .replication_sink(target.host_id(), sim.clock())
                .unwrap()
        )
    );
    assert!(target.store().corrupt_stored_object(&cid));
    assert!(crate::stage2::verified_durable_object(target.store(), &cid).is_none());
    let pass = sim
        .block_on(async move { host.reconcile_once().await })
        .unwrap()
        .unwrap();
    probe.freeze(sim.network_telemetry());
    let ledger = probe.ledger();
    let pulls = ledger.repairs.as_ref().unwrap().pulls(&ledger).unwrap();
    assert_eq!(pulls.len(), 1);
    assert_eq!(pulls[0].intent, Intent::RepairCorruptInPlace);
    assert!(pulls[0].staged.is_some() && pass.roots[0].flushed);
    assert!(crate::stage2::verified_durable_object(target.store(), &cid).is_some());
}

#[test]
fn departure_destroys_a_verified_staged_parent_before_the_root_pass_flushes() {
    let r = run(
        3,
        2,
        r#""depth":1,"fan_out":2"#,
        r#", "participating_hosts":[0,1]"#,
        r#","departures":[{"at_ms":65,"hosts":[1],"repair_horizon_ms":200}]"#,
    );
    let root = &r.work.pulls[0];
    assert_eq!(root.root, root.cid);
    assert!(root.verified.unwrap() < root.staged.unwrap());
    let row = &r.score.rows[0];
    assert_eq!(row.cancelled_ns, Some(65 * MS));
    assert!(row.flush.is_none());
    assert_eq!(row.surplus, [0; 2]);
    assert_eq!(row.wasted, r.work.bills[root.transfers[0].id]);
    assert!(row.wasted.whole().payload_total_bytes() > 0);
}

#[test]
fn lost_last_source_has_a_clock_but_no_missed_opportunity_or_invented_transfer() {
    let r = run(
        4,
        2,
        r#""depth":0,"initial_replica_hosts":[1]"#,
        r#", "participating_hosts":[0,1]"#,
        r#","departures":[{"at_ms":80,"hosts":[0,1],"repair_horizon_ms":200}]"#,
    );
    assert!(r.work.pulls.is_empty());
    let gap = &r.score.opportunities[0];
    assert_eq!(gap.status(), "no_source");
    assert_eq!(gap.deadline, Some(280 * MS));
    assert!(gap.possible_ns.is_none() && gap.first_start_ns.is_none() && gap.restored.is_none());
    assert!(!gap.missed());
}

#[test]
fn pinned_and_voluntary_surplus_is_not_wasted_work() {
    let r = run(
        4,
        2,
        r#""depth":0,"initial_replica_hosts":[1,2]"#,
        r#", "volunteer_hosts":[3]"#,
        "",
    );
    let row = &r.score.rows[0];
    assert_eq!(row.class, "volunteered");
    assert!(row.excess && row.surplus[1] > 0);
    assert_eq!(row.wasted, Bill::default());
    assert!(r.score.exposure[1].other_surplus > 0);
}
