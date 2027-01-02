use super::plan::{Limits, Metric, Schedule, Source};
use super::report::Outcome;
use super::*;
use crate::compare::MetricUnit;
use crate::scorecard::RatioPair;

fn build(control: bool) -> Build {
    Build {
        revision: if control { "a" } else { "b" }.repeat(40),
        sha256: if control { "c" } else { "d" }.repeat(64),
        control,
    }
}

pub(super) fn run(plan: &Plan, control: bool) -> Report<'_> {
    plan.validate().unwrap();
    Report::collect(plan, build(control)).unwrap()
}

pub(super) fn edit<'a>(mut doc: &'a mut Json, path: &str) -> &'a mut Json {
    for key in path.split('.') {
        doc = match doc {
            Json::Object(map) => map.get_mut(key).unwrap(),
            Json::Array(items) => &mut items[key.parse::<usize>().unwrap()],
            _ => panic!("bad test path: {path}"),
        };
    }
    doc
}

fn change(report: &Json, i: usize) -> &std::collections::BTreeMap<String, Json> {
    report.as_object().unwrap()["rows"].as_array().unwrap()[i]
        .as_object()
        .unwrap()["change"]
        .as_object()
        .unwrap()
}

fn trial_fixture() -> Json {
    Json::parse(include_str!(
        "../../../tests/sim_cli_e2e/synthetic-trials.json"
    ))
    .unwrap()
}

fn trial_summary(input: &Json) -> Json {
    let report = trials::summarize(&input.to_canonical_compact().unwrap()).unwrap();
    report.as_object().unwrap()["summary"].clone()
}

#[test]
fn human_trials_rank_early_stops_and_assistance_after_the_cap() {
    let mut input = trial_fixture();
    *edit(&mut input, "trials.0.completed") = Json::Bool(false);
    *edit(&mut input, "trials.0.elapsed_s") = Json::uint(10);
    let mut result = trial_summary(&input);
    assert_eq!(
        edit(&mut result, "human_completion_rate").as_f64(),
        Some(0.4)
    );
    assert_eq!(edit(&mut result, "p50_outcome").as_str(), Some("censored"));
    assert!(edit(&mut result, "human_ttfp_p50_s").is_null());
    assert_eq!(edit(&mut result, "timeouts").as_u64(), Some(1));

    for index in [1, 4] {
        *edit(&mut input, &format!("trials.{index}.completed")) = Json::Bool(false);
    }
    let mut result = trial_summary(&input);
    assert_eq!(
        edit(&mut result, "human_completion_rate").as_f64(),
        Some(0.0)
    );
    assert!(edit(&mut result, "human_ttfp_p50_s").is_null());
}

#[test]
fn human_trials_require_five_clean_first_visits_and_distinguish_empty_from_censored() {
    let mut input = trial_fixture();
    *edit(&mut input, "source") = Json::string("human");
    let status = |record: &Json| edit(&mut trial_summary(record), "cohort_status").clone();
    assert_eq!(status(&input), Json::string("eligible_for_review"));
    for key in ["first_time", "clean_account"] {
        let mut mixed = input.clone();
        *edit(&mut mixed, &format!("trials.3.{key}")) = Json::Bool(false);
        assert_eq!(status(&mixed), Json::string("unclean_or_returning"));
        assert_eq!(
            edit(&mut trial_summary(&mixed), "attempts").as_u64(),
            Some(5)
        );
    }
    *edit(&mut input, "trials.0.elapsed_s") = Json::uint(900);
    *edit(&mut input, "attempts_started") = Json::uint(4);
    let Json::Array(rows) = edit(&mut input, "trials") else {
        panic!()
    };
    rows.truncate(4);
    let mut result = trial_summary(&input);
    assert_eq!(status(&input), Json::string("insufficient_cohort"));
    // Two of four finished: nearest rank is the second actual time, even at the cap.
    assert_eq!(edit(&mut result, "human_ttfp_p50_s").as_u64(), Some(900));
    assert_eq!(edit(&mut result, "p50_outcome").as_str(), Some("measured"));

    *edit(&mut input, "attempts_started") = Json::uint(0);
    *edit(&mut input, "trials") = Json::Array(vec![]);
    let mut result = trial_summary(&input);
    assert_eq!(
        edit(&mut result, "p50_reason").as_str(),
        Some("empty_denominator")
    );
    assert!(edit(&mut result, "human_completion_rate").is_null());
    assert!(edit(&mut result, "human_ttfp_p50_s").is_null());
}

#[test]
fn human_trials_reject_mismatched_conditions_gaps_and_impossible_observations() {
    for (field, value) in [
        (
            "protocol.walkthrough_manifest_sha256",
            Json::string("0".repeat(64)),
        ),
        ("protocol.guide_sha256", Json::string("0".repeat(64))),
        ("protocol.help_policy", Json::string("coached")),
        ("protocol.task", Json::string("two-collections-v1")),
        ("git_commit", Json::string("abc")),
        ("executable_sha256", Json::string("unknown")),
        ("platform", Json::string("any")),
        ("cap_s", Json::uint(901)),
        ("source", Json::string("interim_notes")),
        ("attempts_started", Json::uint(6)),
        ("trials.1.trial_id", Json::uint(1)),
        ("trials.1.elapsed_s", Json::Null),
        ("trials.1.elapsed_s", Json::uint(901)),
        ("trials.1.steps.open", Json::Array(vec![])),
        (
            "trials.1.steps.open",
            Json::parse(r#"["wrong_root", "recovery"]"#).unwrap(),
        ),
        (
            "trials.1.steps.join",
            Json::Array(vec![Json::string("recovery")]),
        ),
        (
            "trials.1.comprehension.source",
            Json::string("private text"),
        ),
    ] {
        let mut input = trial_fixture();
        *edit(&mut input, field) = value;
        assert!(
            trials::summarize(&input.to_canonical_compact().unwrap()).is_err(),
            "{field}"
        );
    }
}

#[test]
fn human_trials_never_pool_navigation_or_score_the_future_editions_template() {
    let mut input = trial_fixture();
    let mut two = trials::template("two-collections-v1").unwrap();
    *edit(&mut input, "protocol") = edit(&mut two, "protocol").clone();
    *edit(&mut input, "arm") = Json::string("alias_second");
    *edit(&mut input, "cap_s") = Json::uint(1200);
    assert!(trials::summarize(&input.to_canonical_compact().unwrap()).is_err());

    let Json::Object(steps) = edit(&mut two, "trials.0.steps") else {
        panic!()
    };
    for step in steps.values_mut() {
        *step = Json::Array(vec![Json::string("action")]);
    }
    let Json::Array(rows) = edit(&mut input, "trials") else {
        panic!()
    };
    rows.truncate(1);
    *edit(&mut input, "attempts_started") = Json::uint(1);
    *edit(&mut input, "trials.0.steps") = edit(&mut two, "trials.0.steps").clone();
    *edit(&mut input, "trials.0.steps.find-band") =
        Json::parse(r#"["wrong_root", "recovery"]"#).unwrap();
    let mut report = trials::summarize(&input.to_canonical_compact().unwrap()).unwrap();
    assert_eq!(
        edit(&mut report, "product_evidence_case").as_str(),
        Some("two-collections-v1")
    );
    let mut result = edit(&mut report, "summary").clone();
    assert_eq!(
        edit(&mut result, "by_step.find-band.actions").as_u64(),
        Some(2)
    );
    for count in ["errors", "recoveries", "wrong_root_attempts"] {
        assert_eq!(
            edit(&mut result, &format!("totals.{count}")).as_u64(),
            Some(1)
        );
    }
    assert_eq!(
        edit(&mut result, "human_completion_rate").as_f64(),
        Some(1.0)
    );
    assert!(edit(&mut result, "human_ttfp_p50_s").is_null());
    assert_eq!(
        edit(&mut result, "p50_reason").as_str(),
        Some("not_first_page")
    );

    let mut local = trials::template("local-editions-v1").unwrap();
    *edit(&mut input, "protocol") = edit(&mut local, "protocol").clone();
    assert!(
        trials::summarize(&input.to_canonical_compact().unwrap())
            .unwrap_err()
            .to_string()
            .contains("template only")
    );
}

#[test]
fn personal_web_joins_real_paths_flushed_copies_and_capacity_on_one_draw() {
    let mut plan = Case::PersonalWebV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &plan.seeds[..1];
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    let mut doc = Json::parse(&text).unwrap();
    let observation = |profile, arm, name| {
        let i = plan
            .metrics
            .iter()
            .position(|m| {
                m.source == Source::Simulated(profile) && m.arm == Some(arm) && m.name == name
            })
            .unwrap();
        format!("rows.{i}.observations.0")
    };
    let mut schedule = None;
    for profile in ["direct", "tor"] {
        let mut before_loss = None;
        for (arm, sites, verified) in [
            ("sam_device_loss", 1, 10),
            ("two_homes_device_loss", 2, 10),
            ("two_homes_home_loss", 2, 9),
        ] {
            let primary = observation(profile, arm, "file_read_success_rate");
            let obs = edit(&mut doc, &primary);
            assert_eq!(edit(obs, "sample.completed").as_u64(), Some(verified));
            assert_eq!(edit(obs, "sample.eligible").as_u64(), Some(12));
            let web = edit(obs, "personal_web");
            let inputs = edit(web, "schedule").clone();
            assert_eq!(&inputs, schedule.get_or_insert(inputs.clone()));
            if sites == 2 {
                let prefix = &edit(web, "run.reads").as_array().unwrap()[..10];
                assert_eq!(prefix, before_loss.get_or_insert_with(|| prefix.to_vec()));
            }
            assert_eq!(
                edit(web, "run.timeline.3.independent_sites").as_u64(),
                Some(sites)
            );
            assert_eq!(
                edit(web, "run.budget_control.outcome").as_str(),
                Some("infeasible_capacity")
            );
            assert_ne!(
                edit(web, "run.reads.0.answer").clone(),
                *edit(web, "run.reads.1.answer")
            );
            for i in 0..5 {
                assert_eq!(
                    edit(web, &format!("run.reads.{i}.wire.requests")).as_u64(),
                    Some(0)
                );
                assert!(edit(web, &format!("diagnostics.openings.{i}.verified_open_ns")).is_null());
            }
            assert_eq!(
                edit(web, "run.reads.2.outcome").as_str(),
                Some("proven_absent")
            );
            assert_eq!(
                edit(web, "run.reads.4.outcome").as_str(),
                Some("unavailable")
            );
            assert_eq!(edit(web, "run.reads.9.outcome").as_str(), Some("verified"));
            assert!(
                edit(web, "diagnostics.openings.9.verified_open_ns")
                    .as_u64()
                    .unwrap()
                    > 0
            );
            assert_eq!(
                edit(web, "diagnostics.openings.9.amplification.1").as_u64(),
                Some(65536)
            );
            let loss = arm == "two_homes_home_loss";
            let recovery = edit(web, "diagnostics.blog_recovery");
            assert_eq!(
                edit(recovery, "met_deadline").as_bool(),
                Some(!loss && profile == "direct")
            );
            assert_eq!(edit(recovery, "censored").as_bool(), Some(loss));
            assert_eq!(
                edit(recovery, "late_restored_ns").is_null(),
                loss || profile == "direct"
            );
            if loss {
                let video = edit(web, "run.reads.14");
                assert_eq!(edit(video, "outcome").as_str(), Some("verified"));
                let held = edit(video, "key.holdings");
                assert_eq!(edit(held, "edition_in_union").as_bool(), Some(true));
                for key in [
                    "complete_edition_disks",
                    "whole_path_disks",
                    "complete_at_other_home",
                ] {
                    assert!(edit(held, key).as_array().unwrap().is_empty());
                }
                // Only two equal uplinks survive. The provider pays nearly
                // twice its capacity share; the three lost disks are excluded.
                let sent = edit(video, "wire.tx_rx_by_disk.3.0").as_u64().unwrap();
                let opening = edit(web, "diagnostics.openings.14");
                let total = edit(opening, "wire_bytes").as_u64().unwrap();
                let shares = edit(opening, "capacity_adjusted_share_by_disk");
                assert!(edit(shares, "0").is_null());
                let n = edit(shares, "3.0").as_u64().unwrap();
                let d = edit(shares, "3.1").as_u64().unwrap();
                assert_eq!(n * total, 2 * sent * d);
                assert_eq!(
                    edit(web, "run.reads.13.key.unavailable_reason").as_str(),
                    Some("missing_object")
                );
                assert!(edit(web, "diagnostics.openings.13.amplification").is_null());
            }
            let hash = edit(web, "run_sha256").clone();
            let share = edit(&mut doc, &observation(profile, arm, "capacity_share_p10"));
            assert_eq!(edit(share, "personal_web.run_sha256"), &hash);
            assert_eq!(edit(share, "sample.eligible").as_u64(), Some(3));
            let slow = edit(&mut doc, &observation(profile, arm, "verified_open_p95_ms"));
            assert_eq!(edit(slow, "outcome").as_str(), Some("censored"));
            assert!(edit(slow, "value").is_null());
        }
    }
    assert!(
        report
            .rows
            .iter()
            .all(|row| row.metric.qualification() == "advisory"
                && row.summary.as_ref().is_none_or(|s| s.values.len() == 1))
    );
}

#[test]
fn personal_web_rejects_incompatible_receipts_false_copies_and_forged_bills() {
    let mut plan = Case::PersonalWebV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    plan.metrics
        .retain(|m| m.arm == Some("two_homes_home_loss"));
    let doc = Json::parse(&run(&plan, false).canonical().unwrap()).unwrap();
    for (path, replacement) in [
        ("seed", Json::uint(1001)),
        ("arm", Json::string("two_homes_device_loss")),
        ("profile", Json::string("tor")),
        ("corpus_sha256", Json::string("0".repeat(64))),
        ("per_host.1.host", Json::uint(0)),
        ("per_host.0.online_ns", Json::uint(120_000_000_000)),
        ("reads.0.wire.requests", Json::uint(1)),
        ("reads.1.answer.sha256", Json::string("a".repeat(64))),
        ("reads.4.outcome", Json::string("proven_absent")),
        ("reads.9.wire.tx_rx_by_disk.0.0", Json::uint(0)),
        ("reads.9.key.cohort", Json::string("fiber")),
        ("reads.9.key.request_index", Json::uint(0)),
        ("reads.14.key.holdings.independent_sites", Json::uint(2)),
        ("timeline.4.at_ns", Json::uint(0)),
    ] {
        let mut bad = doc.clone();
        *edit(
            &mut bad,
            &format!("rows.0.observations.0.personal_web.run.{path}"),
        ) = replacement;
        let err = Report::parse(&plan, &bad.to_canonical_compact().unwrap())
            .err()
            .unwrap();
        assert!(err.to_string().contains("INVARIANT_FAIL"), "{path}: {err}");
    }
    for path in [
        "personal_web.run.trace_fingerprint",
        "personal_web.join.revision",
        "replay_sha256",
    ] {
        let mut bad = doc.clone();
        *edit(&mut bad, &format!("rows.0.observations.0.{path}")) = Json::string("0".repeat(64));
        assert!(Report::parse(&plan, &bad.to_canonical_compact().unwrap()).is_err());
    }
}

#[test]
#[ignore = "larger W1 corpus on the public Full profiles"]
fn personal_web_full_does_not_confuse_the_dual_union_with_a_working_route() {
    let mut plan = Case::PersonalWebV1.plan(Suite::Nightly).unwrap();
    plan.seeds = &plan.seeds[..1];
    plan.metrics
        .retain(|m| m.arm == Some("two_homes_home_loss") && m.name == "file_read_success_rate");
    let text = run(&plan, false).canonical().unwrap();
    Report::parse(&plan, &text).unwrap().check().unwrap();
    let mut doc = Json::parse(&text).unwrap();
    for (i, m) in plan.metrics.iter().enumerate() {
        let video = edit(
            &mut doc,
            &format!("rows.{i}.observations.0.personal_web.run.reads.16"),
        );
        assert_eq!(
            edit(video, "key.holdings.edition_in_union").as_bool(),
            Some(true)
        );
        if m.source == Source::Simulated("dual") {
            assert_eq!(
                edit(video, "key.unavailable_reason").as_str(),
                Some("no_route")
            );
            assert!(edit(video, "answer").is_null());
        } else {
            assert_eq!(edit(video, "outcome").as_str(), Some("verified"));
        }
    }
}

#[test]
fn resilience_keeps_the_same_readers_and_separate_outcomes_on_all_three_profiles() {
    let mut plan = Case::ResilienceV1.plan(Suite::Nightly).unwrap();
    plan.seeds = &plan.seeds[..1];
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    let mut doc = Json::parse(&text).unwrap();
    let mut workload = None;
    for (profile, verified, isolated) in [("direct", 24, 2), ("tor", 30, 0), ("dual", 30, 0)] {
        let path = |arm: &str, name: &str| {
            let i = plan
                .metrics
                .iter()
                .position(|m| {
                    m.source == Source::Simulated(profile) && m.arm == Some(arm) && m.name == name
                })
                .unwrap();
            format!("rows.{i}.observations.0")
        };
        let clean = edit(&mut doc, &path("clean", "read_success_rate"));
        let logical = edit(clean, "resilience.run.inputs.workload_sha256").clone();
        assert_eq!(
            logical.as_str(),
            Some(digest(edit(clean, "resilience.workload")).unwrap().as_str())
        );
        assert_eq!(&logical, workload.get_or_insert(logical.clone()));
        assert_eq!(edit(clean, "sample.completed").as_u64(), Some(verified));
        let cut = edit(&mut doc, &path("interruption", "read_success_rate"));
        assert_eq!(edit(cut, "sample.completed").as_u64(), Some(verified - 2));
        assert_eq!(
            edit(cut, "resilience.lower_traffic_with_fewer_reads").as_bool(),
            Some(true)
        );
        let worst = edit(
            &mut doc,
            &path("interruption", "worst_cohort_read_success_delta"),
        );
        assert_eq!(
            edit(worst, "resilience.cohort").as_str(),
            Some("nat_broadband")
        );
        assert_eq!(edit(worst, "value").as_f64(), Some(-100.0 / 3.0));
        let late = edit(&mut doc, &path("interruption", "ttfp_p95"));
        assert_eq!(edit(late, "outcome").as_str(), Some("censored"));
        assert!(edit(late, "value").is_null());
        for (arm, count) in [
            ("clean", isolated),
            ("interruption", isolated + 1),
            ("invalid_and_silent_replies", isolated),
        ] {
            let row = edit(&mut doc, &path(arm, "honest_peer_isolation_rate"));
            assert_eq!(edit(row, "sample.raw.0").as_u64(), Some(count));
            assert_eq!(edit(row, "sample.raw.1").as_u64(), Some(12));
        }
        let repair = edit(
            &mut doc,
            &path("correlated_provider_loss", "recovery_time_ns"),
        );
        assert_eq!(
            edit(repair, "resilience.degradation").as_str(),
            Some("FAILED")
        );
        assert!(edit(repair, "value").is_null());
        let replies = edit(
            &mut doc,
            &path("invalid_and_silent_replies", "longest_slot_occupation_ms"),
        );
        assert_eq!(edit(replies, "value").as_f64(), Some(2000.0));
    }
    assert!(report.rows.iter().all(|r| r.verdict().is_none()
        && (r.metric.qualification() == "advisory"
            || matches!(r.outcome, Outcome::Unsupported(_)))));
}

#[test]
fn resilience_rejects_reordered_draws_forged_projections_and_unsafe_arms() {
    let mut plan = Case::ResilienceV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &plan.seeds[..2];
    let text = run(&plan, false).canonical().unwrap();
    let doc = Json::parse(&text).unwrap();
    let reject = |bad: &Json| {
        Report::parse(&plan, &bad.to_canonical_compact().unwrap())
            .err()
            .unwrap()
            .to_string()
    };
    let mut bad = doc.clone();
    let Json::Array(rows) = edit(&mut bad, "rows.0.observations") else {
        panic!()
    };
    rows.swap(0, 1);
    assert!(reject(&bad).contains("INVARIANT_FAIL"));
    for path in [
        "rows.1.observations.0.value",
        "rows.0.observations.0.replay_sha256",
    ] {
        let mut bad = doc.clone();
        *edit(&mut bad, path) = Json::Null;
        assert!(reject(&bad).contains("inconsistent"));
    }
    for (path, value) in [
        ("safety.corrupt_accepted_count", Json::uint(1)),
        (
            "sender_bill.per_host.0.peak_live_bytes",
            Json::uint(1 << 25),
        ),
        (
            "sender_bill.per_host.0.peak_durable_bytes",
            Json::uint(1 << 25),
        ),
        ("sender_bill.per_host.0.pinned_evictions", Json::uint(1)),
        ("occupancy.outbound.0.peak_occupied", Json::uint(3)),
        ("opening_speed.cohorts.mobile.completed", Json::uint(7)),
        (
            "opening_speed.cohorts.mobile.deadline_misses",
            Json::uint(7),
        ),
        ("connectivity.heal_ns", Json::uint(0)),
        ("connectivity.window_ns", Json::uint(0)),
        ("trace_fingerprint", Json::string("f".repeat(64))),
    ] {
        let mut bad = doc.clone();
        let record = edit(
            &mut bad,
            "rows.0.observations.0.resilience.run.paired.interruption",
        );
        *edit(record, &format!("observations.{path}")) = value;
        if path != "trace_fingerprint" {
            // Check the underlying audit, not just a stale arm digest.
            *edit(record, "replay_sha256") =
                Json::string(digest(edit(record, "observations")).unwrap());
        }
        let error = reject(&bad);
        assert!(error.contains("INVARIANT_FAIL"), "{path}: {error}");
    }
}

#[test]
fn reader_privacy_projects_the_same_attempts_including_offline_failures_and_timeouts() {
    let mut plan = Case::ReaderPrivacyV1.plan(Suite::Nightly).unwrap();
    plan.seeds = &plan.seeds[..2];
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    let mut doc = Json::parse(&text).unwrap();
    let mut inputs = Vec::new();
    for (i, profile) in ["direct", "tor", "dual"].into_iter().enumerate() {
        let rows = &report.rows[i * 5..][..5];
        let pairs = |j: usize| &rows[j].summary.as_ref().unwrap().values;
        assert_eq!(rows[0].metric.source, Source::Simulated(profile));
        assert_eq!(pairs(0).len(), 2);
        assert_eq!(rows[4].outcome, Outcome::Unmeasurable);
        assert!(rows[4].summary.is_none());
        for j in 0..2 {
            let obs = edit(&mut doc, &format!("rows.{}.observations.{j}", i * 5));
            let eval = edit(obs, "reader.evaluation");
            let input = edit(eval, "logical_input_sha256").clone();
            if i == 0 {
                inputs.push(input);
            } else {
                assert_eq!(inputs[j], input);
            }
            let n = |key: &str| eval.as_object().unwrap()[key].as_u64().unwrap();
            let correct = n("correct");
            assert_eq!(pairs(0)[j], RatioPair::new(correct, 280));
            assert_eq!(pairs(1)[j], RatioPair::new(correct, 360));
            assert_eq!(pairs(2)[j], RatioPair::new(correct, n("predictions")));
            assert_eq!(n("remote_abstentions") + n("predictions"), 280);
            assert_eq!(n("observed_abstentions") + n("predictions"), 26);
            if profile == "direct" {
                assert_eq!(correct, 26);
                assert_eq!(pairs(3)[j].numerator, 1);
            } else {
                assert!((8..26).contains(&correct));
            }
            assert_eq!(edit(eval, "remote_requests.unavailable").as_u64(), Some(20));
            assert_eq!(
                edit(eval, "remote_requests.timed_out_censored").as_u64(),
                Some(20)
            );
            assert_eq!(edit(eval, "offline_only.requests").as_u64(), Some(0));
            let offline = edit(&mut doc, &format!("rows.{}.observations.{j}", i * 5 + 4));
            assert!(edit(offline, "value").is_null());
        }
    }
    for field in [
        "visitor",
        "address",
        "cid",
        "host_id",
        "caller",
        "transcript",
        "answers",
    ] {
        assert!(!text.contains(&format!("\"{field}\":")), "{field}");
    }
    for (path, value) in [
        ("rows.0.result.summary.median_ci95.n", Json::uint(4)),
        (
            "rows.0.result.calibration.false_attribution_rate.0",
            Json::uint(1),
        ),
        ("rows.1.observations.0.sample.raw.1", Json::uint(280)),
        ("rows.4.observations.0.value", Json::uint(0)),
    ] {
        let mut forged = doc.clone();
        *edit(&mut forged, path) = value;
        assert!(
            Report::parse(&plan, &forged.to_canonical_pretty().unwrap()).is_err(),
            "{path}"
        );
    }
}

#[test]
fn reader_privacy_rejects_out_of_scope_evidence_and_control_gaps_before_projection() {
    let mut plan = Case::ReaderPrivacyV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    let metric = &plan.metrics[0];
    let mut samples = reader::collect(&plan, metric, false).unwrap();
    let original = &samples[0];
    for (field, value) in [
        ("offline_only.requests", 1),
        ("remote_requests.observed", 25),
        ("remote_requests.unavailable", 0),
        ("sampled_peers", 3),
        ("session_separation.same_window_matches", 7),
        ("anonymity_set_counts.0", u64::MAX),
    ] {
        let mut bad = original.clone();
        *edit(&mut bad, &format!("evaluation.{field}")) = Json::uint(value);
        assert!(reader::measure(metric, 1000, &bad).is_err(), "{field}");
    }
    let mut extra = original.clone();
    let Json::Object(data) = edit(&mut extra, "evaluation") else {
        panic!()
    };
    data.insert("audit_capture".into(), Json::Array(vec![]));
    assert!(reader::measure(metric, 1000, &extra).is_err());
    *edit(&mut samples[0], "calibration") = edit(&mut samples[0], "evaluation").clone();
    assert!(reader::validate(&plan, metric, &samples).is_err());
}

#[test]
fn role_privacy_projects_one_checked_population_per_profile_without_pooling_replays() {
    for (id, input, width, eligible, observed) in [
        ("holder-privacy-v1", "holder", 2, 14, 4),
        ("publisher-privacy-v1", "publisher", 3, 80, 6),
    ] {
        let mut plan = Case::parse(id).unwrap().plan(Suite::Nightly).unwrap();
        plan.seeds = &plan.seeds[..5];
        let text = run(&plan, false).canonical().unwrap();
        let report = Report::parse(&plan, &text).unwrap();
        report.check().unwrap();
        for field in [
            "host_id",
            "peer_id",
            "address",
            "cid",
            "transcript",
            "authors",
            "audit",
        ] {
            assert!(!text.contains(&format!("\"{field}\":")), "{field}");
        }
        let mut doc = Json::parse(&text).unwrap();
        let mut inputs = Vec::new();
        for (i, profile) in ["direct", "tor", "dual"].into_iter().enumerate() {
            let start = width * i;
            let rows = &report.rows[start..start + width];
            assert_eq!(rows[0].metric.source, Source::Simulated(profile));
            if id == roles::HOLDER && profile == "direct" {
                for row in rows {
                    assert!(matches!(row.outcome, Outcome::Unsupported(_)));
                    assert!(
                        row.summary.is_none() && row.verdict().is_none() && row.sampling.is_none()
                    );
                }
                continue;
            }
            let results = edit(&mut doc, &format!("rows.{start}.result"));
            assert_eq!(
                edit(results, "population.eligible").as_u64(),
                Some(eligible * 5)
            );
            assert_eq!(
                edit(results, "population.observed").as_u64(),
                Some(observed * 5)
            );
            let controls = edit(results, "calibration.controls");
            assert!(edit(controls, &format!("no_evidence.{}", rows[1].metric.name)).is_null());
            assert_eq!(
                edit(controls, "no_evidence.reason").as_str(),
                Some("no_predictions")
            );
            assert!(
                edit(controls, "unrelated.false_attributions")
                    .as_u64()
                    .unwrap()
                    > 0
            );
            if id == roles::HOLDER {
                assert!(edit(controls, "unrelated.cross_collection_holder_link_rate").is_null());
                assert_eq!(
                    edit(controls, "unrelated.reason").as_str(),
                    Some("no_eligible_cases")
                );
            }
            let pairs = |j: usize| &rows[j].summary.as_ref().unwrap().values;
            assert_eq!(pairs(0).len(), 5);
            let mut current = Vec::new();
            for j in 0..5 {
                let path = format!("rows.{start}.observations.{j}.{input}.evaluation");
                let eval = edit(&mut doc, &path);
                current.push(edit(eval, "logical_input_sha256").clone());
                let counts = edit(eval, "population").as_object().unwrap();
                let n = |k: &str| counts[k].as_u64().unwrap();
                let correct = n("correct");
                assert_eq!(pairs(0)[j], RatioPair::new(correct, eligible));
                assert_eq!(pairs(1)[j], RatioPair::new(correct, n("predictions")));
                assert_eq!(n("predictions"), correct + n("false_attributions"));
                assert_eq!(n("unseen") + n("observed_abstentions"), n("abstentions"));
                if id == roles::PUBLISHER {
                    assert_eq!(pairs(2)[j], RatioPair::new(correct, observed));
                    assert_eq!(n("abstentions") + n("predictions"), eligible);
                    assert_eq!(edit(eval, "activity.authored_objects").as_u64(), Some(200));
                    assert_eq!(
                        edit(eval, "activity.outbound_announcements").as_u64(),
                        Some(100)
                    );
                    assert_eq!(edit(eval, "activity.declined").as_u64(), Some(20));
                    assert_eq!(
                        edit(eval, "activity.timed_out_before_delivery").as_u64(),
                        Some(20)
                    );
                } else {
                    assert_eq!(n("abstentions") + correct, eligible);
                    assert_eq!(edit(eval, "requests.unavailable").as_u64(), Some(120));
                    assert_eq!(
                        edit(eval, "requests.timed_out_censored").as_u64(),
                        Some(120)
                    );
                }
            }
            if !inputs.is_empty() {
                assert_eq!(current, inputs);
            }
            inputs = current;
        }
        let (markdown, change) = analysis::compare(&report, &report).unwrap();
        assert!(!markdown.contains("PASS"));
        assert_eq!(
            change.as_object().unwrap()["rows"]
                .as_array()
                .unwrap()
                .len(),
            width * 3
        );
        for path in [
            format!("rows.{width}.result.calibration.controls"),
            format!("rows.{width}.observations.0.{input}.evaluation.activity"),
            format!("rows.{width}.observations.0.{input}.evaluation.trace_fingerprint"),
            format!("rows.{}.observations.0.sample.raw", width + 1),
        ] {
            let mut bad = doc.clone();
            *edit(&mut bad, &path) = Json::Null;
            assert!(
                Report::parse(&plan, &bad.to_canonical_pretty().unwrap()).is_err(),
                "{path}"
            );
        }
    }
}

#[test]
fn role_privacy_rechecks_calibration_errors_and_requires_every_seed_and_control() {
    let mut plan = Case::PublisherPrivacyV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    let metric = &plan.metrics[0];
    let samples = roles::collect(&plan, metric, false).unwrap();
    assert!(roles::validate(&plan, metric, &[]).is_err());
    let mut wrong = samples.clone();
    *edit(&mut wrong[0], "calibration.population.correct") = Json::uint(0);
    *edit(&mut wrong[0], "calibration.population.false_attributions") = Json::uint(6);
    let error = roles::validate(&plan, metric, &wrong).err().unwrap();
    assert!(error.to_string().contains("5%"));
    let mut overlap = samples.clone();
    *edit(&mut overlap[0], "calibration") = edit(&mut overlap[0], "evaluation").clone();
    assert!(roles::validate(&plan, metric, &overlap).is_err());
    for (field, bad) in [
        ("sampled_peers", 1),
        ("activity.retries_after_late_ack", 0),
        ("activity.standalone_envelope_updates", 0),
        ("population.predictions", u64::MAX),
        ("population.eligible", 200),
    ] {
        let mut bad_sample = samples[0].clone();
        *edit(&mut bad_sample, &format!("evaluation.{field}")) = Json::uint(bad);
        assert!(
            roles::measure(metric, 1000, &bad_sample).is_err(),
            "{field}"
        );
    }
}

#[test]
fn fairness_pairs_the_same_demand_and_reconciles_actual_host_egress_in_all_profiles() {
    let mut plan = Case::FairnessV1.plan(Suite::Nightly).unwrap();
    plan.seeds = &[10000];
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    let mut doc = Json::parse(&text).unwrap();
    for (profile, eligible, nat, mobile, tor_only) in [
        ("direct", 6, 0, 0, 0),
        ("tor", 15, 3, 3, 3),
        ("dual", 12, 0, 3, 3),
    ] {
        let index = |name: &str, cohort: Option<&str>| {
            report
                .rows
                .iter()
                .position(|r| {
                    r.metric.source == Source::Simulated(profile)
                        && r.metric.name == name
                        && r.metric.cohort == cohort
                })
                .unwrap()
        };
        let bill = index("honest_egress_bytes", None);
        let observation = edit(&mut doc, &format!("rows.{bill}.observations.0.fairness"));
        assert_eq!(
            edit(observation, "run.manifest_sha256").as_str(),
            Some(plan.workload_sha256.as_str())
        );
        assert_eq!(edit(observation, "run.reads.eligible").as_u64(), Some(48));
        assert!(edit(observation, "read_results.failed").as_u64().unwrap() > 0);
        let hosts = edit(observation, "run.measurement.per_host")
            .as_array()
            .unwrap()
            .to_vec();
        let wire = edit(observation, "run.stage2_wire").as_array().unwrap();
        assert_eq!((hosts.len(), wire.len()), (20, 20));
        let (mut total, mut control) = (0, 0);
        for (host, counters) in hosts.iter().zip(wire) {
            let (host, counters) = (host.as_object().unwrap(), counters.as_object().unwrap());
            assert_eq!(host["host"], counters["host"]);
            let sent = counters["control_tx_bytes"].as_u64().unwrap();
            let tx = sent + counters["payload_tx_bytes"].as_u64().unwrap();
            assert_eq!(host["egress_bytes"].as_u64(), Some(tx));
            control += sent;
            total += tx;
        }
        assert!(control > 0 && total > control);
        assert_eq!(
            report.rows[bill].summary.as_ref().unwrap().values,
            [RatioPair::new(total, 1)]
        );
        assert_eq!(
            edit(observation, "diagnostics.community.eligible").as_u64(),
            Some(eligible)
        );
        for (cohort, count) in [
            ("nat_broadband", nat),
            ("mobile", mobile),
            ("tor_only", tor_only),
        ] {
            let group = edit(observation, &format!("diagnostics.cohorts.{cohort}"));
            assert_eq!(edit(group, "eligible").as_u64(), Some(count));
            let row = &report.rows[index("capacity_share_p10", Some(cohort))];
            assert_eq!(row.summary.is_none(), count == 0);
            if count == 0 {
                assert_eq!(row.outcome, Outcome::Unmeasurable);
            }
        }
        if profile == "direct" {
            assert_eq!(
                edit(observation, "diagnostics.cohorts.tor_only.egress_bytes").as_u64(),
                Some(0)
            );
            assert_eq!(
                edit(observation, "read_results.ttfp_p95_censored").as_bool(),
                Some(true)
            );
            assert!(edit(observation, "read_results.ttfp_p95_ns").is_null());
        }
    }
    assert!(
        report
            .rows
            .iter()
            .all(|r| r.metric.qualification() == "advisory" && r.verdict().is_none())
    );
}

#[test]
fn fairness_rechecks_the_sender_bill_before_accepting_any_projected_row() {
    let mut plan = Case::FairnessV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    let text = run(&plan, false).canonical().unwrap();
    let checked = Report::parse(&plan, &text).unwrap();
    checked.check().unwrap();
    let rows = analysis::pr_rows(&checked).unwrap();
    assert!(rows.contains("simulated `direct`") && rows.contains("simulated `tor`"));
    assert!(rows.contains("advisory: measured") && rows.contains("advisory: unmeasurable"));
    let mut doc = Json::parse(&text).unwrap();
    let observation = edit(&mut doc, "rows.0.observations.0.fairness");
    assert_eq!(
        edit(observation, "diagnostics.community.eligible_idle").as_u64(),
        Some(1)
    );
    assert_eq!(
        edit(observation, "diagnostics.per_host.0.peak_minute.online_ns").as_u64(),
        Some(30_000_000_000)
    );
    let nat = plan
        .metrics
        .iter()
        .position(|m| {
            m.name == "capacity_share_p10"
                && m.cohort == Some("nat_broadband")
                && m.source == Source::Simulated("direct")
        })
        .unwrap();
    let unavailable = edit(&mut doc, &format!("rows.{nat}.observations.0"));
    assert!(edit(unavailable, "value").is_null());
    assert_eq!(
        edit(unavailable, "fairness.unavailable_reason").as_str(),
        Some("no_eligible_contributors")
    );
    let reject = |path: &str, replacement| {
        let mut bad = doc.clone();
        *edit(&mut bad, path) = replacement;
        Report::parse(&plan, &bad.to_canonical_pretty().unwrap())
            .err()
            .unwrap()
            .to_string()
    };
    for (path, value) in [
        ("safety.corrupt_accepted_count", 1),
        ("measurement.per_host.0.peak_live_bytes", 2_097_153),
        ("measurement.per_host.0.peak_durable_bytes", 2_097_153),
        ("measurement.per_host.0.pinned_evictions", 1),
        ("measurement.per_host.0.pinned_count", 0),
        ("measurement.per_host.0.upload_spans.0.1", 1),
        ("measurement.per_host.0.eligible_online_ns", 0),
        ("stage2_wire.0.payload_tx_bytes", 0),
        ("reads.eligible", 15),
    ] {
        let error = reject(
            &format!("rows.0.observations.0.fairness.run.{path}"),
            Json::uint(value),
        );
        assert!(error.contains("INVARIANT_FAIL"), "{path}: {error}");
    }
    for path in [
        "rows.0.observations.0.fairness.run.trace_fingerprint",
        "rows.1.observations.0.fairness.run_sha256",
        "rows.1.observations.0.replay_sha256",
    ] {
        assert!(reject(path, Json::string("0".repeat(64))).contains("inconsistent"));
    }
}

#[test]
fn retained_access_reconciles_both_copies_and_counts_denials_separately() {
    let mut plan = Case::AccessRevocationV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    assert!(matches!(report.rows[2].outcome, Outcome::Unsupported(_)));
    assert!(report.rows[2].summary.is_none());
    let mut doc = Json::parse(&text).unwrap();
    for (index, row) in report.rows[..2].iter().enumerate() {
        assert_eq!(row.summary.as_ref().unwrap().median, RatioPair::new(20, 20));
        let obs = edit(&mut doc, &format!("rows.{index}.observations.0"));
        assert_eq!(edit(obs, "sample.checked").as_u64(), Some(55));
        for (role, allowed, denied) in [
            ("authorized", 6, 0),
            ("retained", 6, 0),
            ("revoked", 5, 5),
            ("subtree", 3, 12),
            ("blind_helper", 0, 18),
        ] {
            let counts = edit(obs, &format!("access.attempts_by_role.{role}"));
            assert_eq!(edit(counts, "authorized_attempts").as_u64(), Some(allowed));
            assert_eq!(edit(counts, "unauthorized_attempts").as_u64(), Some(denied));
            assert_eq!(edit(counts, "unauthorized_decrypt_count").as_u64(), Some(0));
        }
        // One 151-byte draft slot leaves. Only three DAG nodes and the
        // bare-parent commit change; two copies cross the simulated wire.
        let costs = edit(obs, "access.costs");
        for (field, expected) in [
            ("initial.envelope_bytes_written", 566),
            ("initial.envelope_bytes_sent", 1132),
            ("update.envelope_bytes_written", 415),
            ("update.envelope_bytes_sent", 830),
            ("update.dag_bytes_written", 694),
            ("update.commit_bytes_written", 271),
            ("edit_bytes_written", 965),
            ("edit_bytes_sent", 1930),
            ("peer_requests", 33),
            ("request_bytes", 1188),
            ("response_bytes", 8811),
            ("incremental_round_trips", 1),
            ("retained_read_requests", 0),
        ] {
            assert_eq!(edit(costs, field).as_u64(), Some(expected), "{field}");
        }
    }
    assert!(!text.contains("synthetic page") && !text.contains("ObjectKey"));
}

#[test]
fn retained_access_rejects_missing_controls_false_denials_and_disclosures() {
    let plan = Case::AccessRevocationV1.plan(Suite::PrSmoke).unwrap();
    let metric = &plan.metrics[0];
    let observation = (plan.observe)(metric, 1000, false).unwrap();
    for (path, value) in [
        (
            "probes.new_after_edit.revoked.protected",
            Json::string("verified"),
        ),
        (
            "probes.new_after_edit.revoked.envelope",
            Json::string("verified"),
        ),
        (
            "probes.new_after_edit.blind_helper.shared",
            Json::string("verified"),
        ),
        (
            "probes.before_edit.subtree.root",
            Json::string("unavailable"),
        ),
        (
            "probes.old_after_edit.blind_helper.commit",
            Json::string("unknown"),
        ),
        ("probes.new_after_edit.retained", Json::Null),
        (
            "attempts_by_role.revoked.unauthorized_attempts",
            Json::uint(4),
        ),
        ("audit.clear_key_disclosures", Json::uint(1)),
        ("audit.corrupt_accepted_count", Json::uint(1)),
        ("audit.storage_budget_violations", Json::uint(1)),
        ("audit.pinned_eviction_count", Json::uint(1)),
        ("audit.downgrade_accepted_count", Json::uint(1)),
        ("audit.downgrade_checks", Json::uint(0)),
        ("audit.keys_checked", Json::uint(12)),
        ("audit.objects_checked", Json::uint(11)),
        ("audit.requests_checked", Json::uint(32)),
        ("costs.retained_read_requests", Json::uint(1)),
        ("costs.incremental_round_trips", Json::uint(0)),
        ("costs.update.envelope_bytes_sent", Json::uint(415)),
    ] {
        let mut bad = observation.clone();
        *edit(&mut bad, path) = value;
        assert!(access::measure(metric, &bad).is_err(), "{path}");
    }
}

#[test]
fn retained_access_lost_positive_is_counted_and_fails_the_advisory_run() {
    let mut plan = Case::AccessRevocationV1.plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    plan.observe = |metric, seed, control| {
        let mut observation = access::observe(metric, seed, control)?;
        *edit(&mut observation, "probes.new_after_edit.retained.protected") =
            Json::string("missing_permission");
        let counts = edit(&mut observation, "attempts_by_role.retained");
        *edit(counts, "verified_reads") = Json::uint(5);
        *edit(counts, "failed_authorized_reads") = Json::uint(1);
        Ok(observation)
    };
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    assert!(
        report
            .check()
            .unwrap_err()
            .to_string()
            .contains("1 of 20 entitled reads failed")
    );
    assert_eq!(report.rows[0].outcome, Outcome::Failed);
    assert!(report.rows[0].summary.is_none());
    let mut doc = Json::parse(&text).unwrap();
    let totals = edit(&mut doc, "rows.0.totals");
    assert_eq!(edit(totals, "eligible").as_u64(), Some(20));
    assert_eq!(edit(totals, "failed_attempts").as_u64(), Some(1));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn visit_fixture() -> Json {
    let manifest = include_bytes!("../../../../../scenarios/walkthrough/day1-public.json");
    let commands = Json::parse(
        r#"[
        {"actor":"owner","argv":["install","collective"],"peer_requests":null},
        {"actor":"owner","argv":["collective","serve","./town"],"peer_requests":null},
        {"actor":"owner","argv":["share","y"],"peer_requests":null},
        {"actor":"newcomer","argv":["install","collective"],"peer_requests":null},
        {"actor":"newcomer","argv":["copy","public_link"],"peer_requests":null},
        {"actor":"newcomer","argv":["collective","join","@public_link"],"peer_requests":1},
        {"actor":"newcomer","argv":["open","town/page-07.txt"],"peer_requests":1}
    ]"#,
    )
    .unwrap();
    object([
        ("platform", Json::string(std::env::consts::OS)),
        ("isolation", Json::string("fresh_account_directories")),
        ("clean_machine_qualification", Json::string("pending")),
        (
            "walkthrough_manifest_sha256",
            Json::string(sha256_hex(manifest)),
        ),
        ("executable_sha256", Json::string("a".repeat(64))),
        ("ci_scripted_duration_ms", Json::uint(123)),
        ("commands", commands),
        ("owner_actions", Json::uint(3)),
        ("newcomer_actions", Json::uint(4)),
        ("verified_pages", Json::uint(1)),
        ("checks_completed", Json::Bool(true)),
    ])
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn preview_recounts_a_visit_without_promoting_machine_or_human_evidence() {
    let mut plan = Case::PublicPreviewV1.plan(Suite::PrSmoke).unwrap();
    plan.metrics.retain(|m| {
        m.name == "install_to_first_page_steps" || matches!(m.source, Source::Human(_))
    });
    let dir = tempfile::tempdir().unwrap();
    let visit = dir.path().join("install_to_first_page_steps.json");
    let collect = || preview::from_test_run(&plan, build(false), dir.path()).unwrap();
    save(&visit, &visit_fixture().to_canonical_compact().unwrap()).unwrap();
    let text = collect().canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    report.check().unwrap();
    let rows = analysis::pr_rows(&report).unwrap();
    assert!(rows.contains("advisory: measured") && rows.contains("not_scheduled"));
    assert_eq!(
        report.rows[0].summary.as_ref().unwrap().median,
        RatioPair::new(4, 1)
    );
    assert!(report.rows[0].verdict().is_none());
    for human in &report.rows[1..] {
        assert!(matches!(human.outcome, Outcome::NotScheduled(_)));
        assert!(human.summary.is_none());
    }
    let mut unexpected = visit_fixture();
    *edit(&mut unexpected, "commands.6.peer_requests") = Json::uint(2);
    std::fs::write(&visit, unexpected.to_canonical_compact().unwrap()).unwrap();
    let rejected = collect();
    assert!(rejected.check().is_err());
    assert!(
        analysis::pr_rows(&rejected)
            .unwrap()
            .contains("advisory: failed")
    );
    let original = Json::parse(&text).unwrap();
    for (path, value) in [
        ("observations.0.walkthrough.newcomer_actions", Json::uint(3)),
        ("observations.0.walkthrough.verified_pages", Json::uint(0)),
        (
            "observations.0.walkthrough.commands.6.peer_requests",
            Json::uint(2),
        ),
        (
            "observations.0.walkthrough.clean_machine_qualification",
            Json::string("qualified"),
        ),
        (
            "observations.0.walkthrough.walkthrough_manifest_sha256",
            Json::string("0".repeat(64)),
        ),
        ("observations.0.sample.raw", Json::uint(3)),
    ] {
        let mut forged = original.clone();
        *edit(&mut forged, &format!("rows.0.{path}")) = value;
        assert!(
            Report::parse(&plan, &forged.to_canonical_pretty().unwrap()).is_err(),
            "{path}"
        );
    }
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn failed_preview_attempts_keep_their_actions_but_never_score_a_shorter_visit() {
    let mut plan = Case::PublicPreviewV1.plan(Suite::PrSmoke).unwrap();
    plan.metrics.truncate(1);
    for (fault, observed) in [("hidden", 5), ("unverified", 4), ("extra_call", 4)] {
        let mut visit = visit_fixture();
        match fault {
            "hidden" => {
                let Json::Array(actions) = edit(&mut visit, "commands") else {
                    panic!()
                };
                let mut setup = actions[3].clone();
                *edit(&mut setup, "argv") = Json::parse(r#"["collective","--version"]"#).unwrap();
                actions.insert(4, setup);
            }
            "unverified" => *edit(&mut visit, "verified_pages") = Json::uint(0),
            _ => *edit(&mut visit, "commands.6.peer_requests") = Json::uint(2),
        }
        *edit(&mut visit, "newcomer_actions") = Json::uint(observed);
        let sample = preview::measure(&plan.metrics[0], &visit).unwrap();
        assert_eq!(
            sample,
            object([("failure", Json::string("failed"))]),
            "{fault}"
        );
    }

    plan.observe = |_, _, _| {
        let mut visit = visit_fixture();
        let Json::Array(actions) = edit(&mut visit, "commands") else {
            panic!()
        };
        actions.pop();
        *edit(&mut visit, "newcomer_actions") = Json::uint(3);
        *edit(&mut visit, "verified_pages") = Json::uint(0);
        *edit(&mut visit, "checks_completed") = Json::Bool(false);
        Ok(visit)
    };
    let text = run(&plan, false).canonical().unwrap();
    let report = Report::parse(&plan, &text).unwrap();
    assert!(report.check().is_err());
    assert_eq!(report.rows[0].outcome, Outcome::Failed);
    assert!(report.rows[0].summary.is_none());
    let mut saved = Json::parse(&text).unwrap();
    assert_eq!(
        edit(
            &mut saved,
            "rows.0.observations.0.walkthrough.newcomer_actions"
        )
        .as_u64(),
        Some(3)
    );
    assert!(edit(&mut saved, "rows.0.observations.0.value").is_null());
    assert_eq!(
        edit(&mut saved, "rows.0.totals.failed_attempts").as_u64(),
        Some(1)
    );
}

#[test]
fn rejects_unregistered_inputs_changed_units_partial_replays_and_forged_totals() {
    let plan = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    let text = run(&plan, true).canonical().unwrap();
    let doc = Json::parse(&text).unwrap();
    assert_eq!(
        Report::parse(&plan, &text).unwrap().canonical().unwrap(),
        text
    );
    let reject = |value: &Json| {
        Report::parse(&plan, &value.to_canonical_pretty().unwrap())
            .err()
            .expect("invalid evidence")
            .to_string()
    };
    for (path, bad) in [
        ("schema_version", Json::uint(2)),
        ("report_kind", Json::string("scorecard_milestone")),
        ("build.revision", Json::string("f".repeat(40))),
        ("provenance.context.family", Json::string("other")),
        (
            "provenance.context.input_sha256.fixture",
            Json::string("a".repeat(64)),
        ),
        ("provenance.context.seeds.1", Json::uint(1000)),
        (
            "rows.0.measure.profile_sha256",
            Json::string("b".repeat(64)),
        ),
        ("rows.0.measure.definition_id", Json::string("other.v1")),
        ("rows.0.measure.unit", Json::string("ratio")),
        ("rows.0.measure.qualification", Json::string("unsupported")),
        ("rows.0.observations.4.sample.raw.1", Json::uint(19)),
        ("rows.0.observations.4.sample.raw.0", Json::float(14.0)),
        ("rows.0.observations.4.sample.completed", Json::uint(21)),
        (
            "rows.0.observations.4.replay_sha256",
            Json::string("0".repeat(64)),
        ),
        ("rows.0.result.summary.worst", Json::float(1.0)),
        ("rows.0.totals.eligible", Json::uint(99)),
        (
            "rows.1.observations.1.sample.raw",
            Json::uint128(u128::from(u64::MAX) + 1),
        ),
        ("rows.1.observations.1.sample.raw", Json::float(564.0)),
        ("rows.1.totals.numerator", Json::uint(1)),
        ("rows.2.result.summary.median", Json::float(0.0)),
    ] {
        let mut forged = doc.clone();
        *edit(&mut forged, path) = bad;
        assert!(forged != doc, "{path}");
        reject(&forged);
    }
    for path in ["rows", "rows.1.observations", "provenance.context.seeds"] {
        let mut forged = doc.clone();
        let Json::Array(array) = edit(&mut forged, path) else {
            panic!()
        };
        array.swap(0, 1);
        reject(&forged);
        let Json::Array(array) = edit(&mut forged, path) else {
            panic!()
        };
        array[1] = array[0].clone();
        reject(&forged);
        let Json::Array(array) = edit(&mut forged, path) else {
            panic!()
        };
        array.remove(0);
        reject(&forged);
    }
    for (field, value) in [
        ("checked", 19),
        ("safety.corrupt_accepted_count", 1),
        ("safety.storage_budget_violations", 1),
        ("safety.pinned_eviction_count", 1),
        ("safety.rule_violations", 1),
    ] {
        let mut forged = doc.clone();
        *edit(
            &mut forged,
            &format!("rows.3.observations.4.sample.{field}"),
        ) = Json::uint(value);
        assert!(reject(&forged).contains("INVARIANT_FAIL"));
    }
}

#[test]
fn failures_and_empty_denominators_never_become_a_shorter_series_or_a_zero() {
    let mut plan = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    plan.metrics[0].exclusions = Some("ineligible_items");
    plan.observe = |metric, seed, control| {
        let mut sample = synthetic::observe(metric, seed, control)?;
        if !control {
            match (metric.source, metric.unit, seed) {
                (Source::Simulated("direct"), MetricUnit::Rate, 1004) => {
                    *edit(&mut sample, "eligible") = Json::uint(0);
                    *edit(&mut sample, "completed") = Json::uint(0);
                    *edit(&mut sample, "raw") = Json::Array(vec![Json::uint(0), Json::uint(0)]);
                }
                (Source::Simulated("tor"), MetricUnit::Rate, _) => {
                    *edit(&mut sample, "completed") = Json::uint(0);
                    *edit(&mut sample, "raw.0") = Json::uint(0);
                }
                (Source::Simulated("direct"), MetricUnit::Bytes, 1002) => {
                    return Ok(object([("failure", Json::string("failed"))]));
                }
                (Source::Simulated("tor"), MetricUnit::Bytes, 1003) => {
                    return Ok(object([("failure", Json::string("missing"))]));
                }
                _ => {}
            }
        }
        Ok(sample)
    };
    let after = run(&plan, false).canonical().unwrap();
    let candidate = Report::parse(&plan, &after).unwrap();
    assert!(candidate.check().is_err());
    assert_eq!(candidate.rows[0].outcome, Outcome::Unmeasurable);
    assert_eq!(candidate.rows[1].outcome, Outcome::Failed);
    assert_eq!(
        candidate.rows[2].summary.as_ref().unwrap().median,
        RatioPair::new(0, 20)
    );
    assert_eq!(candidate.rows[3].outcome, Outcome::Missing);
    let (text, diff) = analysis::compare(&run(&plan, true), &candidate).unwrap();
    for i in [0, 1, 3, 4, 5] {
        assert!(change(&diff, i)["absolute_change"].is_null());
        assert!(change(&diff, i)["paired_delta"].is_null());
    }
    assert_eq!(
        change(&diff, 2)["classification"].as_str(),
        Some("INSUFFICIENT_SEEDS")
    );
    assert!(text.contains("empty_denominator") && text.contains("measured 0.00%"));
    assert!(text.contains("unsupported") && text.contains("not_scheduled"));
}

#[test]
fn five_exact_pairs_do_not_infer_from_replays_or_subtract_rounded_medians() {
    let mut plan = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    plan.observe = |m, seed, control| {
        let mut sample = synthetic::observe(m, seed, control)?;
        if m.unit == MetricUnit::Bytes {
            let series = if control {
                [0, 10, 20, 30, 40]
            } else {
                [40, 11, 30, 34, 0]
            };
            *edit(&mut sample, "raw") = Json::uint((1 << 63) + series[(seed - 1000) as usize]);
        }
        Ok(sample)
    };
    let a = run(&plan, true);
    let b = run(&plan, false);
    a.check().unwrap();
    b.check().unwrap();
    let rows = analysis::pr_rows(&b).unwrap();
    assert!(rows.contains("advisory: measured") && rows.contains("`tor` (n=5)"));
    assert!(
        !["PASS", "TARGET_MET", "IMPROVED", "REGRESSED"]
            .iter()
            .any(|s| rows.contains(s))
    );
    let (text, diff) = analysis::compare(&a, &b).unwrap();
    assert_eq!(analysis::compare(&a, &b).unwrap().1, diff);
    assert!(!text.contains("IMPROVED") && !text.contains("REGRESSED"));
    let bytes = change(&diff, 1);
    assert_eq!(bytes["absolute_change"].as_f64(), Some(10.0));
    let paired = bytes["paired_delta"].as_object().unwrap();
    assert_eq!(paired["n"].as_u64(), Some(5));
    assert_eq!(paired["median"].as_f64(), Some(4.0));
    assert!(paired["ci95_low"].as_f64().unwrap() < 0.0);
    assert_eq!(
        Report::parse(&plan, &b.canonical().unwrap())
            .unwrap()
            .rows
            .len(),
        6
    );
}

#[test]
fn nightly_requires_predeclared_effect_and_agreement_per_profile() {
    let mut plan = Case::SyntheticV1.plan(Suite::Nightly).unwrap();
    let compare = |p: &Plan| analysis::compare(&run(p, true), &run(p, false)).unwrap().1;
    let diff = compare(&plan);
    for (i, class) in [
        (0, "IMPROVED"),
        (1, "NO_USEFUL_EFFECT_DECLARED"),
        (2, "REGRESSED"),
        (4, "NOISE"),
    ] {
        let result = change(&diff, i);
        assert_eq!(result["classification"].as_str(), Some(class));
        let paired = result["paired_delta"].as_object().unwrap();
        assert_eq!(paired["n"].as_u64(), Some(20));
        if matches!(class, "IMPROVED" | "REGRESSED") {
            assert!(paired["wilcoxon_p"].as_f64().unwrap() < 0.05);
            let (low, high) = (
                paired["ci95_low"].as_f64().unwrap(),
                paired["ci95_high"].as_f64().unwrap(),
            );
            assert!(if i == 0 { low > 0.0 } else { high < 0.0 });
        }
    }
    plan.metrics[0].min_abs = Some(0.11);
    assert_eq!(
        change(&compare(&plan), 0)["classification"].as_str(),
        Some("NOISE")
    );
}

#[test]
fn reviewed_series_changes_have_no_delta_and_unrelated_families_are_rejected() {
    let a = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    let mut b = Case::SyntheticV2.plan(Suite::PrSmoke).unwrap();
    let before = run(&a, true);
    let (text, diff) = analysis::compare(&before, &run(&b, false)).unwrap();
    assert!(text.contains("NEW SERIES") && text.contains("no delta"));
    assert!(change(&diff, 0)["absolute_change"].is_null());
    assert!(change(&diff, 0)["paired_delta"].is_null());
    assert!(Report::parse(&b, &before.canonical().unwrap()).is_err());
    b.family = "unrelated";
    assert!(analysis::compare(&before, &run(&b, false)).is_err());
}

#[test]
fn trial_ids_are_not_seeds_and_incomplete_percentiles_are_censored() {
    let mut plan = Case::SyntheticV1.plan(Suite::Nightly).unwrap();
    plan.metrics.retain(|m| !m.source.simulated());
    for m in &mut plan.metrics {
        m.trial_ids = &crate::suite::DEFAULT_FULL_ADR_SEEDS;
        m.schedule = Schedule::Due { checks: 10 };
        m.unit = MetricUnit::Milliseconds;
        m.percentile = Some(90);
    }
    plan.observe = |m, _, control| {
        let completed = if matches!(m.source, Source::Physical(_)) {
            9
        } else {
            8
        };
        Ok(object([
            (
                "raw",
                Json::uint(if control { 2_000_000 } else { 1_000_000 }),
            ),
            ("checked", Json::uint(10)),
            ("eligible", Json::uint(10)),
            ("completed", Json::uint(completed)),
            ("trace_fingerprint", Json::Null),
            (
                "safety",
                object([
                    ("corrupt_accepted_count", Json::uint(0)),
                    ("storage_budget_violations", Json::uint(0)),
                    ("pinned_eviction_count", Json::uint(0)),
                    ("rule_violations", Json::uint(0)),
                ]),
            ),
        ]))
    };
    let after = run(&plan, false);
    let (_, diff) = analysis::compare(&run(&plan, true), &after).unwrap();
    assert_eq!(change(&diff, 0)["absolute_change"].as_f64(), Some(-1.0));
    assert!(change(&diff, 0)["paired_delta"].is_null());
    assert_eq!(after.rows[1].outcome, Outcome::Censored);
    assert!(change(&diff, 1)["absolute_change"].is_null());
}

#[test]
fn staged_qualification_and_rollback_require_the_matching_plan_and_report() {
    let mut trial = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    let advisory = run(&trial, false).canonical().unwrap();
    trial.metrics[0].baseline_ref = Some("synthetic-reference");
    assert!(run(&trial, false).rows[0].verdict().is_none());
    trial.metrics[0].limits = Some(Limits {
        reference: "synthetic-trial",
        floor: RatioPair::new(16, 20),
        target: RatioPair::new(19, 20),
        worst: Some(RatioPair::new(15, 20)),
        enforced: false,
    });
    let baselined = run(&trial, true);
    assert_eq!(
        baselined.rows[0].verdict().as_deref(),
        Some("TRIAL_FLOOR_FAIL")
    );
    baselined.check().unwrap();
    let mut approved = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    approved.metrics[0] = trial.metrics[0].clone();
    approved.metrics[0].limits.as_mut().unwrap().enforced = true;
    let enforced = run(&approved, true);
    assert!(
        enforced
            .check()
            .unwrap_err()
            .to_string()
            .contains("FLOOR_FAIL")
    );
    assert_eq!(enforced.rows[2].metric.qualification(), "advisory");
    assert!(Report::parse(&approved, &advisory).is_err());
    assert!(Report::parse(&trial, &enforced.canonical().unwrap()).is_err());
    let (_, diff) = analysis::compare(&baselined, &enforced).unwrap();
    assert!(change(&diff, 0)["paired_delta"].is_null());
    assert!(!change(&diff, 2)["paired_delta"].is_null());

    let last_good = run(&approved, false).canonical().unwrap();
    let mut broken = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    broken.metrics = approved.metrics.clone();
    broken.metrics[0].definition_id = "incompatible.v2";
    assert!(Report::parse(&broken, &last_good).is_err());
    let restored = Report::parse(&approved, &last_good).unwrap();
    restored.check().unwrap();
    assert_eq!(restored.rows[0].metric.qualification(), "enforced");
    assert!(
        Report::parse(&approved, &enforced.canonical().unwrap())
            .unwrap()
            .check()
            .is_err()
    );
}

#[test]
fn observer_changes_on_replay_fail_before_scoring() {
    use std::sync::atomic::{AtomicBool, Ordering};

    fn unstable(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
        static SECOND: AtomicBool = AtomicBool::new(false);
        let mut sample = synthetic::observe(metric, seed, control)?;
        if SECOND.swap(true, Ordering::Relaxed) {
            *edit(&mut sample, "completed") = Json::uint(0);
        }
        Ok(sample)
    }

    let mut plan = Case::SyntheticV1.plan(Suite::PrSmoke).unwrap();
    plan.observe = unstable;
    let build = Build {
        revision: "a".repeat(40),
        sha256: "b".repeat(64),
        control: false,
    };
    let error = Report::collect(&plan, build).err().unwrap();
    assert!(error.to_string().contains("INVARIANT_FAIL"));
}
