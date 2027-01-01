use std::sync::LazyLock;

use collective_host::GetObjectRequest;

use super::ledger::Traffic;
use super::metrics::{Group, Groups, Sample};
use super::score::{Decision, evaluate};
use super::*;

static TINY: LazyLock<Plan> =
    LazyLock::new(|| Plan::new(Case::PersonalWeb { tiny: true }).unwrap());

fn set(row: &mut Json, key: &str, value: Json) {
    let Json::Object(fields) = row else {
        panic!("not an object")
    };
    fields.insert(key.into(), value);
}

// A single reader observation, deliberately neither a mount nor a full run.
fn first_listing(plan: &Plan) -> (Json, Json, Json) {
    let trial = field(&plan.document, "trial").unwrap();
    let snapshot = &list(trial, "snapshots").unwrap()[0];
    let source = object(
        ["id", "root_cid", "reachable_sha256", "source_bytes"]
            .map(|key| (key, field(snapshot, key).unwrap().clone())),
    );
    let graph = plan.graphs[0].as_ref().unwrap();
    let cid = graph.root.cid();
    let received = graph.objects[cid].len() as u64;
    let sent = GetObjectRequest::new(cid.clone()).encode().len() as u64;
    let mut empty = Json::parse(
        r#"{
        "cache_bytes":0,"resident_cids":[],"evictions":0,"source_requests":0,"requested_cids":[],
        "request_bytes":0,"reply_bytes":0,"retries":0,"source_failures":0,"requests":0,
        "prefetch_charged":0,"prefetch_requests_charged":0,"cache_hits":0,"lookups":0,"reads":0,
        "mutations":0,"busy":0,"active":0,"handles":0,"nodes":0,"peak_active":0,
        "background_requests":0,"background_wire_bytes":0,"background_source_requests":0,
        "peak_window_wire":0,"peak_window_prefetch":0,"peak_window_attempts":0,"peak_bookkeeping":0,
        "peak_window_requests":0
    }"#,
    )
    .unwrap();
    set(&mut empty, "peak_cache", Json::uint(received));
    let mut initial = empty.clone();
    set(&mut initial, "evictions", Json::uint(1));
    let mut costs = empty.clone();
    for (key, n) in [
        ("request_bytes", sent),
        ("reply_bytes", received),
        ("source_requests", 1),
        ("cache_bytes", received),
        ("requests", 1),
        ("peak_window_wire", sent + received),
        ("peak_window_attempts", 1),
        ("peak_window_requests", 1),
        ("peak_active", 1),
    ] {
        set(&mut costs, key, Json::uint(n));
    }
    for key in ["requested_cids", "resident_cids"] {
        set(
            &mut costs,
            key,
            Json::Array(vec![Json::string(cid.to_text())]),
        );
    }
    let step = object([
        ("phase", Json::string("one_shot")),
        ("path", Json::string("")),
        ("request_index", Json::uint(0)),
        ("actual", plan.targets[0].request.expected.json()),
        ("costs", costs),
        ("partial_bytes", Json::uint(0)),
        ("first_byte_ns", Json::Null),
        ("first_window_ns", Json::Null),
        ("wall_ns", Json::uint(50)),
        ("cpu_us", Json::uint(1)),
        ("process_peak_before_bytes", Json::uint(100)),
        ("process_peak_rss_bytes", Json::uint(101)),
        ("application_buffer_bytes", Json::uint(32)),
    ]);
    let arm = object([
        ("arm", Json::string("reader")),
        ("visit_index", Json::uint(0)),
        ("pid", Json::uint(1)),
        ("pair", Json::uint(0)),
        ("offline", Json::Bool(false)),
        ("read_ahead", Json::Bool(false)),
        ("negotiated_read_ahead", Json::Null),
        ("root_cid", Json::string(cid.to_text())),
        (
            "budgets",
            field(field(trial, "policy").unwrap(), "budgets")
                .unwrap()
                .clone(),
        ),
        ("source", source),
        ("cleaned", Json::Bool(true)),
        ("failed", Json::Bool(false)),
        ("initial", initial),
        ("tail", empty),
        ("setup_ns", Json::uint(1)),
        ("join_ns", Json::uint(1)),
        ("attach_ns", Json::Null),
        ("teardown_ns", Json::uint(1)),
        ("process_peak_rss_bytes", Json::uint(101)),
    ]);
    let mut build = field(&plan.document, "generator").unwrap().clone();
    set(
        &mut build,
        "command",
        Json::string("mount-trial --check-reader PLAN OUTPUT"),
    );
    set(&mut build, "rustc", Json::string("test compiler"));
    let raw = object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("mount_benchmark_raw")),
        ("mode", Json::string("reader_check")),
        ("plan", plan.document.clone()),
        ("build", build),
        ("stop", Json::Null),
        ("veto", Json::Bool(false)),
        ("machine", Json::Null),
        ("operator", Json::Null),
    ]);
    (raw, arm, step)
}

#[test]
fn recheck_the_handoff_before_scoring_and_never_promote_a_control() {
    let plan = &TINY;
    let (mut raw, mut row, step) = first_listing(plan);
    set(&mut row, "steps", Json::Array(vec![step]));
    set(&mut raw, "arms", Json::Array(vec![row.clone()]));
    let report = evaluate(plan, Some(&raw)).unwrap();
    assert_eq!(text(&report, "verdict").unwrap(), "inconclusive");
    let observations = list(&report, "observations").unwrap();
    assert_eq!(observations.len(), 1);
    assert_eq!(
        number(
            field(&observations[0], "reader").unwrap(),
            "source_requests"
        )
        .unwrap(),
        1
    );
    assert!(field(&observations[0], "mount").unwrap().is_null());
    for (key, wrong) in [
        ("budgets", Json::Null),
        ("visit_index", Json::uint(1)),
        ("pair", Json::uint(1)),
    ] {
        let mut changed = row.clone();
        set(&mut changed, key, wrong);
        set(&mut raw, "arms", Json::Array(vec![changed]));
        let report = evaluate(plan, Some(&raw)).unwrap();
        assert!(!field(&report, "validation_error").unwrap().is_null());
        assert!(list(&report, "observations").unwrap().is_empty());
    }
    let mut stale = plan.document.clone();
    set(&mut stale, "trial_sha256", Json::string("different"));
    set(&mut raw, "plan", stale);
    let report = evaluate(plan, Some(&raw)).unwrap();
    assert!(text(&report, "validation_error").unwrap().contains("stale"));
}

#[test]
fn false_absence_bad_wire_and_residue_veto_even_without_gui_or_remaining_pairs() {
    let (mut raw, row, step) = first_listing(&TINY);
    for fault in ["absence", "wire", "residue"] {
        let mut row = row.clone();
        let mut step = step.clone();
        match fault {
            "absence" => set(&mut step, "actual", Json::string("absent")),
            "wire" => {
                let mut costs = field(&step, "costs").unwrap().clone();
                set(&mut costs, "reply_bytes", Json::uint(0));
                set(&mut step, "costs", costs);
            }
            _ => set(&mut row, "cleaned", Json::Bool(false)),
        }
        set(&mut row, "steps", Json::Array(vec![step]));
        set(&mut raw, "arms", Json::Array(vec![row]));
        let report = evaluate(&TINY, Some(&raw)).unwrap();
        assert_eq!(text(&report, "verdict").unwrap(), "rejected");
        assert!(
            !list(&report, "pending_human_verification")
                .unwrap()
                .is_empty()
        );
    }
}

fn sample(pair: usize, wall: u64) -> Sample {
    Sample {
        pair: pair as u64,
        wall,
        first: Some(wall),
        window: Some(wall),
        useful: 256,
        complete: true,
        traffic: Traffic::default(),
        cpu: 1,
        peak: 1,
        application: 256,
        kernel: None,
        callbacks: 1,
        lookups: 1,
        reads: 0,
        background: 0,
        background_wire: 0,
        failures: 0,
        setup: 1,
        join: 1,
        attach: None,
        teardown: 1,
    }
}

#[test]
fn primary_is_the_percentile_of_paired_differences_not_the_difference_of_percentiles() {
    let trial = field(&TINY.document, "trial").unwrap();
    let slot = list(trial, "visits")
        .unwrap()
        .iter()
        .position(|v| {
            TINY.targets[number(v, "target_index").unwrap() as usize].kind() == "blog_post"
        })
        .unwrap();
    let mut groups = Groups::from([((slot, 0), Group::default())]);
    let group = groups.get_mut(&(slot, 0)).unwrap();
    for pair in 0..PAIRS {
        group
            .reader
            .push(sample(pair, if pair < 2 { 1 } else { 100_000_000 }));
        group.mount.push(sample(
            pair,
            if pair < 2 { 1 + EXTRA_NS } else { 100_000_000 },
        ));
    }
    let run = |groups: &Groups| {
        let mut decision = Decision::default();
        let rows = metrics::summarize(&TINY, groups, &mut decision).unwrap();
        let paired = field(&rows[0], "paired_extra_first_byte_or_latency_ns").unwrap();
        (number(paired, "p95").unwrap(), decision.verdict())
    };
    assert_eq!(run(&groups), (EXTRA_NS, "eligible"));
    for i in 0..2 {
        groups.get_mut(&(slot, 0)).unwrap().mount[i] = sample(i, 2 + EXTRA_NS);
    }
    assert_eq!(run(&groups), (EXTRA_NS + 1, "rejected"));
}

#[test]
fn cold_music_prefix_uses_single_part_bound_while_music_playback_keeps_one_point_one_limit() {
    let trial = field(&TINY.document, "trial").unwrap();
    let visits = list(trial, "visits").unwrap();
    let find_cold = |operation: &str| {
        visits
            .iter()
            .position(|v| {
                TINY.targets[number(v, "target_index").unwrap() as usize].kind() == operation
                    && !v.as_object().unwrap()["read_ahead"].as_bool().unwrap()
                    && list(v, "steps").unwrap()[0].as_object().unwrap()["phase"]
                        == Json::string("one_shot")
            })
            .unwrap()
    };
    let make_sample = |useful: u64, wire: u64| {
        let mut s = sample(0, 1_000_000);
        s.useful = useful;
        s.traffic = Traffic {
            attempts: 4,
            wire,
            ..Traffic::default()
        };
        s
    };
    let verdict = |slot: usize, useful: u64, wire: u64| {
        let mut group = Group::default();
        group.reader.push(make_sample(useful, wire));
        group.mount.push(make_sample(useful, wire));
        let groups = Groups::from([((slot, 0), group)]);
        let mut decision = Decision::default();
        metrics::summarize(&TINY, &groups, &mut decision).unwrap();
        decision.verdict()
    };

    let prefix_slot = find_cold("music_prefix");
    let prefix_useful = 64 << 10;
    let one_part_wire = (MIB as u64) + 1024;
    assert_eq!(
        verdict(prefix_slot, prefix_useful, one_part_wire),
        "eligible"
    );
    assert_eq!(
        verdict(prefix_slot, prefix_useful, 17 * prefix_useful + 1),
        "rejected"
    );

    let playback_slot = find_cold("music_playback");
    let playback_useful = (MIB as u64) + 17;
    assert_eq!(
        verdict(playback_slot, playback_useful, playback_useful + 2048),
        "eligible"
    );
    assert_eq!(
        verdict(
            playback_slot,
            playback_useful,
            playback_useful * 11 / 10 + 1
        ),
        "rejected"
    );
}
