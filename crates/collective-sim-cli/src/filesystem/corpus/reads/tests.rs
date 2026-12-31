use super::*;
use crate::filesystem::corpus::chunks::{Algorithm, Policy};
use crate::filesystem::corpus::graph::Profile;
use crate::filesystem::corpus::{Case, Origin, PUBLISHER_BUDGET, Source, Workload, flat, ready};
use crate::json::JsonValue as Json;
use collective_fs::draft::file::FileSchema;
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_sim::SimFaultAction;
use collective_transport::Bytes;

fn plan(origin: Origin) -> Plan {
    let mut workload = Workload::default();
    workload.add("test", origin).unwrap();
    workload.schedule(Case::Quick).unwrap();
    let control = ready(flat::check(Case::Quick, &workload)).unwrap();
    Plan::new(Case::Quick, workload.requests, control.graphs).unwrap()
}

fn simulate(sim: &mut Simulator, plan: &Arc<Plan>) -> Result<Run, Error> {
    run(
        sim,
        &HostConfig::new(PUBLISHER_BUDGET),
        TransportKind::Sim,
        plan,
        None,
    )
}

fn group<'a>(report: &'a Json, phase: &str, kind: &str) -> &'a BTreeMap<String, Json> {
    report.as_object().unwrap()["summary"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g.as_object().unwrap())
        .find(|g| g["phase"].as_str() == Some(phase) && g["operation"].as_str() == Some(kind))
        .unwrap()
}

#[test]
fn personal_web_withholds_timings_on_one_wrong_history_pair() {
    use crate::filesystem::Links;
    use crate::filesystem::corpus::Corpus;
    use std::path::Path;

    let case = Case::PersonalWeb { tiny: true };
    let mut workload = Workload::generate(case).unwrap();
    // Every individual read still verifies, but these two revisions differ.
    let corrected = workload
        .checkpoints
        .iter_mut()
        .find(|c| c.id == "correction")
        .unwrap();
    corrected.same_as = Some(0);
    let corpus = Corpus::checked(case, workload).unwrap();
    assert!(corpus.controls[0].graphs.is_empty());
    let links =
        Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))
            .unwrap();
    let report = measure(case, &[1000], corpus, &links).unwrap();
    assert!(!report.passed);
    assert_eq!(report.json.as_object().unwrap()["profiles"], Json::Null);
}

#[test]
fn width_one_preserves_the_original_serial_trace_paths_and_charges() {
    use crate::filesystem::corpus::Corpus;

    let mut workload = Workload::generate(Case::Parallel).unwrap();
    // The legacy source has no caller cancellation handle.
    workload
        .requests
        .retain(|r| r.fault != Some(Fault::Interrupt));
    let corpus = Corpus::checked(Case::Parallel, workload).unwrap();
    let [control] = corpus.controls.try_into().ok().unwrap();
    assert!(control.report.passed);
    let plan = Arc::new(Plan::new(Case::Parallel, corpus.requests, control.graphs).unwrap());
    let original = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
    let mut scheduled = run(
        &mut Simulator::with_seed(1000),
        &HostConfig::new(PUBLISHER_BUDGET),
        TransportKind::Sim,
        &plan,
        Some(Schedule::Serial),
    )
    .unwrap();
    for visit in &mut scheduled.visits {
        for sample in [
            &mut visit.one_shot,
            &mut visit.cold_list,
            &mut visit.after_listing,
            &mut visit.repeat,
        ] {
            let sample = sample.as_mut().unwrap();
            let metrics = sample.pages.take().unwrap();
            assert_eq!(metrics.consumed, sample.lookups);
            assert_eq!(metrics.waves, sample.requests.len() as u64);
        }
    }
    assert_eq!(original.trace, scheduled.trace);
    assert_eq!(original.visits, scheduled.visits);
}

#[test]
fn batch_excludes_cached_siblings_when_finishing_a_partial_listing() {
    use crate::filesystem::corpus::Corpus;

    let mut w = Workload::default();
    let target = w.add("wide", Origin::Catalog(257)).unwrap();
    for op in [Op::List(Some(32)), Op::List(None)] {
        w.requests.push(Request {
            target,
            path: String::new(),
            expected: w.checkpoints[target].image.answer("", &op).unwrap(),
            op,
            fault: None,
        });
    }
    let corpus = Corpus::checked(Case::Batch, w).unwrap();
    let [control] = corpus.controls.try_into().ok().unwrap();
    let mut plan = Plan::new(Case::Batch, corpus.requests, control.graphs).unwrap();
    plan.targets[1].parent_listing = 0; // Prime only the first window.
    let run = run(
        &mut Simulator::with_seed(1000),
        &HostConfig::new(PUBLISHER_BUDGET),
        TransportKind::Sim,
        &Arc::new(plan),
        Some(Schedule::Batch),
    )
    .unwrap();
    let visit = &run.visits[1];
    let first = visit.cold_list.as_ref().unwrap();
    let full = visit.after_listing.as_ref().unwrap();
    assert_eq!(full.local_hits, 3);
    assert!(full.requests.iter().all(|cid| !first.lookups.contains(cid)));
    let calls = &full.pages.as_ref().unwrap().calls;
    assert_eq!(
        calls.iter().map(|c| c.cids.len()).collect::<Vec<_>>(),
        [1, 3, 4, 1]
    );
    assert_eq!(visit.repeat.as_ref().unwrap().network_calls(), 0);
}

#[test]
fn catalog_gap_proofs_are_charged_and_one_over_limit_read_fails_the_arm() {
    use crate::filesystem::corpus::{catalogs, combined::GAP};
    use collective_fs::draft::catalog::Layout;

    let mut w = Workload::default();
    w.add("names-256", Origin::Catalog(256)).unwrap();
    w.add("names-257", Origin::Catalog(257)).unwrap();
    w.schedule(Case::Catalogs).unwrap();
    let mut checks = audit::ColdChecks::default();
    for control in ready(catalogs::check(&w)).unwrap() {
        let layout = control.graphs[0]
            .as_ref()
            .unwrap()
            .profile
            .catalog_layout()
            .unwrap();
        let plan = Arc::new(Plan::new(Case::Catalogs, w.requests.clone(), control.graphs).unwrap());
        let mut run = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
        let result = checks.record("direct", 1000, &plan, &run).unwrap();
        let ordered = layout == Layout::Ordered;
        let fields = result.as_object().unwrap();
        assert_eq!(
            fields["max_extra_requests"],
            Json::uint(if ordered { 8 } else { 0 })
        );
        let gap = |fault| {
            w.requests
                .iter()
                .position(|r| r.path == GAP && r.fault == fault)
                .unwrap()
        };
        let cold = |fault| run.visits[gap(fault)].one_shot.as_ref().unwrap();
        let good = cold(None);
        assert_eq!(good.requests.len(), if ordered { 3 } else { 1 });
        assert!(cold(Some(Fault::Missing)).failure.is_some());
        let corrupt = cold(Some(Fault::Corrupt));
        assert_eq!(corrupt.corrupt_rejections, 1);
        assert_eq!(corrupt.metadata_objects + 1, good.metadata_objects);
        assert_eq!(corrupt.reply_bytes, good.reply_bytes);
        let retry = cold(Some(Fault::DropOnce));
        assert_eq!(retry.lookups, good.lookups);
        assert_eq!(retry.requests.len(), good.requests.len() + 1);
        assert!(retry.request_bytes > good.request_bytes);
        assert_eq!(retry.reply_bytes, good.reply_bytes);

        if layout == Layout::Adaptive {
            let observed = run.visits[gap(None)].one_shot.as_mut().unwrap();
            observed.directory_calls[0] += 2;
            observed.directory_requests += 2;
            let error = checks.record("direct", 1000, &plan, &run).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("3 serial metadata calls vs 1 flat")
            );
        }
    }
}

#[test]
fn manifests_charge_retries_reject_bad_tails_and_gate_each_cold_read() {
    use crate::filesystem::corpus::{combined::SCAN, manifests};

    let mut w = Workload::default();
    w.add(
        "original",
        Origin::Import(vec![(SCAN, Source::Binary(2 * WINDOW))]),
    )
    .unwrap();
    w.schedule(Case::Manifests).unwrap();
    let controls = ready(manifests::check(&w)).unwrap();
    let mut checks = audit::ColdChecks::default();
    for control in controls {
        let policy = control.graphs[0].as_ref().unwrap().profile;
        let plan =
            Arc::new(Plan::new(Case::Manifests, w.requests.clone(), control.graphs).unwrap());
        let mut run = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
        checks.record("direct", 1000, &plan, &run).unwrap();
        for (request, visit) in w.requests.iter().zip(&run.visits) {
            let cold = visit.one_shot.as_ref().unwrap();
            match request.kind() {
                "missing_data" | "corrupt_data" => {
                    assert!(cold.failure.is_some() && cold.leaf_payload_bytes > 0);
                    assert_eq!(cold.useful_bytes, 0);
                }
                "retry_data" => {
                    assert_eq!(cold.requests.len(), cold.lookups.len() + 1);
                    assert_eq!(cold.round_trips, cold.lookups.len() as u64);
                    assert_eq!(cold.useful_bytes, WINDOW as u64);
                }
                _ => {}
            }
            assert!(visit.repeat.as_ref().unwrap().requests.is_empty());
        }
        // A single expensive target may not disappear in a percentile.
        if matches!(policy, Profile::Combined(_, manifests::Manifest::Adaptive)) {
            let last = run.visits.last_mut().unwrap().one_shot.as_mut().unwrap();
            last.metadata_requests += 3;
            assert!(checks.record("direct", 1000, &plan, &run).is_err());
        }
    }
}

#[test]
fn sizing_counts_real_intersecting_leaves_not_target_strides_or_siblings() {
    use crate::filesystem::corpus::{MIB, SCAN};

    let mut w = Workload::default();
    w.add(
        "scan",
        Origin::Import(vec![
            (SCAN, Source::Binary(2 * MIB)),
            ("sibling", Source::Text("not requested", 1)),
        ]),
    )
    .unwrap();
    w.schedule(Case::Sizes).unwrap();
    let mut requests = w.requests;
    requests.retain(|r| matches!(r.op, Op::List(_) | Op::Range(_, "cross_boundary_range")));
    for (algorithm, target, leaves, payload) in [
        (Algorithm::Fixed, MIB, 2, 2 * MIB as u64),
        // The sixth Gear part covers the whole window across the 1 MiB mark.
        (Algorithm::Gear, MIB / 4, 1, 253_957),
    ] {
        let policy = Policy::new(algorithm, WINDOW, target, MIB).unwrap();
        let profile = Profile::Sizes(policy, FileSchema::V1);
        let graph = profile.import(w.checkpoints[0].image.entries()).unwrap();
        let plan = Arc::new(Plan::new(Case::Sizes, requests.clone(), vec![Some(graph)]).unwrap());
        let run = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
        let read = &run.visits[1];
        for (sample, metadata) in [
            (read.one_shot.as_ref().unwrap(), 2),
            (read.after_listing.as_ref().unwrap(), 1),
        ] {
            assert_eq!(sample.useful_bytes, WINDOW as u64);
            assert_eq!(sample.requests.len(), metadata + leaves);
            assert_eq!(sample.remote_body_bytes, payload);
            assert_eq!(sample.leaf_payload_bytes, payload);
            assert_eq!(sample.metadata_requests, metadata as u64);
            assert_eq!(
                sample.reply_bytes - sample.metadata_reply_bytes,
                payload + 31 * leaves as u64
            );
        }
        let repeat = read.repeat.as_ref().unwrap();
        assert_eq!(repeat.leaf_payload_bytes, payload);
        assert_eq!(repeat.remote_body_bytes, 0);
        assert!(repeat.requests.is_empty());
    }
}

#[test]
fn a_cutoff_changes_the_fetch_not_the_name_or_verified_content() {
    use crate::filesystem::corpus::{MIB, SCAN};

    let mut w = Workload::default();
    w.add(
        "page_4097",
        Origin::Import(vec![
            (SCAN, Source::Fill(1, 4097)),
            ("sibling", Source::Fill(2, 4097)),
        ]),
    )
    .unwrap();
    w.schedule(Case::Sizes).unwrap();
    let policy = Policy::new(Algorithm::Fixed, WINDOW, MIB, MIB).unwrap();
    for (schema, inline) in [(FileSchema::V1, 0), (FileSchema::Inline16KiB, 4097)] {
        let profile = Profile::Sizes(policy, schema);
        let graph = profile.import(w.checkpoints[0].image.entries()).unwrap();
        let plan = Arc::new(Plan::new(Case::Sizes, w.requests.clone(), vec![Some(graph)]).unwrap());
        let run = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
        let lookup = run.visits[1].one_shot.as_ref().unwrap();
        assert_eq!(lookup.remote_body_bytes, inline);
        assert_eq!(lookup.useful_bytes, 0);
        let read = run.visits[2].one_shot.as_ref().unwrap();
        assert_eq!(read.metadata_bytes + inline, read.metadata_reply_bytes);
        assert_eq!(read.inline_payload_bytes, inline);
        assert_eq!(read.leaf_payload_bytes, 4097 - inline);
        assert_eq!(read.remote_body_bytes, 4097);
        assert_eq!(read.useful_bytes, 4097);
        assert_eq!(read.requests.len(), if inline == 0 { 3 } else { 2 });
        assert_eq!(read.metadata_requests, 2);
    }
}

#[test]
fn a_lost_attempt_and_a_corrupt_last_part_both_cost_wire_but_only_one_page_completes() {
    let mut workload = Workload::default();
    workload
        .add(
            "page",
            Origin::Import(vec![("page", Source::Fill(7, 4097))]),
        )
        .unwrap();
    workload.schedule(Case::Quick).unwrap();
    workload.requests.reverse(); // Fault the open, not the listing.
    let control = ready(flat::check(Case::Quick, &workload)).unwrap();
    let plan = Arc::new(Plan::new(Case::Quick, workload.requests, control.graphs).unwrap());
    let mut sim = Simulator::with_seed(1000);
    sim.inject_next_fault(None, None, Some(OP_GET_OBJECT), SimFaultAction::SilentDrop);
    let retried = simulate(&mut sim, &plan).unwrap();
    let good = retried.visits[0].one_shot.as_ref().unwrap();
    assert_eq!(good.requests.len(), 4);
    assert_eq!(good.requests[0], good.requests[1]);
    assert_eq!(good.round_trips, 3);
    assert_eq!(good.retries, 1);
    let sent: u64 = good
        .requests
        .iter()
        .map(|cid| GetObjectRequest::new(cid.clone()).encode().len() as u64)
        .sum();
    assert_eq!(good.request_bytes, sent);
    assert_eq!(good.useful_bytes, 4097);

    let mut sim = Simulator::with_seed(1001);
    for cid in &good.lookups[..2] {
        sim.inject_next_fault(
            None,
            None,
            Some(OP_GET_OBJECT),
            SimFaultAction::ReturnBytes(Bytes::copy_from_slice(&plan.objects[cid])),
        );
    }
    sim.inject_next_fault(
        None,
        None,
        Some(OP_GET_OBJECT),
        SimFaultAction::bit_flip(100, 1),
    );
    let rejected = simulate(&mut sim, &plan).unwrap();
    let bad = rejected.visits[0].one_shot.as_ref().unwrap();
    assert_eq!(bad.lookups, good.lookups);
    assert_eq!(bad.corrupt_rejections, 1);
    assert!(bad.failure.is_some());
    assert_eq!(bad.useful_bytes, 0);
    assert_eq!(bad.reply_bytes, good.reply_bytes);
    let elapsed = good.elapsed_ns;
    let wire = good.reply_bytes + bad.reply_bytes + good.request_bytes + bad.request_bytes;
    let runs = [(1000, retried), (1001, rejected)];
    let report = report::profile("direct", "test", &plan, &runs, &mut String::new()).unwrap();
    let stats = group(&report, "one_shot", "first_page");
    assert_eq!(stats["eligible_attempts"], Json::uint(2));
    assert_eq!(stats["verified_successes"], Json::uint(1));
    assert_eq!(stats["p50_ns"], Json::uint(elapsed));
    assert_eq!(stats["p50_censored"], Json::Bool(false));
    assert_eq!(stats["p95_censored"], Json::Bool(true));
    let costs = stats["costs"].as_object().unwrap();
    assert_eq!(costs["wire_bytes"], Json::uint(wire));
    assert_eq!(
        costs["wire_bytes_per_useful_byte"],
        Json::float(wire as f64 / 4097.0)
    );
}

#[test]
fn missing_directory_proof_is_unavailable_and_cannot_prime_a_warm_read() {
    let mut plan = plan(Origin::Catalog(3));
    plan.objects.clear();
    let plan = Arc::new(plan);
    let run = simulate(&mut Simulator::with_seed(1000), &plan).unwrap();
    let report =
        report::profile("direct", "test", &plan, &[(1000, run)], &mut String::new()).unwrap();
    let stats = group(&report, "one_shot", "lookup_miss");
    assert_eq!(stats["eligible_attempts"], Json::uint(1));
    assert_eq!(stats["verified_successes"], Json::uint(0));
    assert_eq!(stats["p95_ns"], Json::Null);
    let costs = stats["costs"].as_object().unwrap();
    assert!(costs["request_bytes"].as_u64().unwrap() > 0);
    assert_eq!(costs["wire_bytes_per_useful_byte"], Json::Null);
    let warm = group(&report, "after_listing", "lookup_miss");
    assert_eq!(warm["eligible_attempts"], Json::uint(0));
    assert_eq!(warm["costs"], Json::Null);
    let run = &report.as_object().unwrap()["runs"].as_array().unwrap()[0];
    let miss = run.as_object().unwrap()["operations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|op| op.as_object().unwrap())
        .find(|op| op["operation"].as_str() == Some("lookup_miss"))
        .unwrap();
    assert_eq!(miss["outcome"], Json::string("unavailable"));
}

#[test]
fn equal_content_on_the_wrong_path_and_an_omitted_name_fail_the_audit() {
    let mut tree = plan(Origin::Import(vec![
        ("a/page", Source::Text("shared", 1)),
        ("b/page", Source::Text("shared", 1)),
        ("b/other", Source::Directory),
    ]));
    let page = tree
        .targets
        .iter_mut()
        .find(|t| t.request.path == "a/page")
        .unwrap();
    page.request.path = "b/page".into();
    let error = simulate(&mut Simulator::with_seed(1000), &Arc::new(tree)).unwrap_err();
    assert!(
        error.to_string().contains("unexpected lookup path"),
        "{error}"
    );

    let mut catalog = plan(Origin::Catalog(3));
    let listing = catalog
        .targets
        .iter_mut()
        .find(|t| matches!(t.request.op, Op::List(None)))
        .unwrap();
    listing.request.op = Op::List(Some(2));
    let error = simulate(&mut Simulator::with_seed(1000), &Arc::new(catalog)).unwrap_err();
    assert!(
        error.to_string().contains("disagrees with logical archive"),
        "{error}"
    );
}
