//! Multi-suite `thresholds.suites` partitioning, per-suite active dimension
//! coverage, and suite-scoped comparison parity tests.

use std::collections::{BTreeMap, BTreeSet};

use crate::compare::*;
use crate::json::JsonValue;
use crate::scorecard::SCORECARD_SCHEMA_VERSION;

use super::fixtures::{build_stage2_suite_report_json, stage2_focused_thresholds_json};

#[test]
fn multi_suite_thresholds_validates_partitions_per_suite_coverage_and_profiles() {
    // Parse the existing Stage 2 focused thresholds fixture and build a
    // valid multi-suite thresholds document covering pr_smoke (direct+tor),
    // full_adr (direct+tor+dual), and holdout (direct+tor+dual).
    let base_cfg = JsonValue::parse(stage2_focused_thresholds_json()).expect("valid fixture");
    let base_scenarios = base_cfg.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap();
    let open_direct = base_scenarios["stage1-opening-speed"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["opening_speed"]
        .clone();
    let dur_direct = base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["durability"]
        .clone();
    let hc_direct = base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["hosting_cost"]
        .clone();
    let edit_direct = base_scenarios["stage2-edits"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["edit_cost"]
        .clone();

    let make_all4_profile = || {
        let mut m = BTreeMap::new();
        m.insert("opening_speed".to_owned(), open_direct.clone());
        m.insert("durability".to_owned(), dur_direct.clone());
        m.insert("hosting_cost".to_owned(), hc_direct.clone());
        m.insert("edit_cost".to_owned(), edit_direct.clone());
        JsonValue::Object(m)
    };
    let make_open_profile = || {
        let mut m = BTreeMap::new();
        m.insert("opening_speed".to_owned(), open_direct.clone());
        JsonValue::Object(m)
    };
    let make_scenario = |include_dual: bool, all4: bool| {
        let prof = || {
            if all4 {
                make_all4_profile()
            } else {
                make_open_profile()
            }
        };
        let mut s = BTreeMap::new();
        s.insert("direct".to_owned(), prof());
        s.insert("tor".to_owned(), prof());
        if include_dual {
            s.insert("dual".to_owned(), prof());
        }
        JsonValue::Object(s)
    };

    let make_multi_doc = |suites_map: BTreeMap<String, JsonValue>,
                          scenarios_map: BTreeMap<String, JsonValue>| {
        let mut root = base_cfg.as_object().unwrap().clone();
        root.insert("suites".to_owned(), JsonValue::Object(suites_map));
        root.insert("scenarios".to_owned(), JsonValue::Object(scenarios_map));
        JsonValue::Object(root).to_canonical_pretty().unwrap()
    };

    let mut valid_suites = BTreeMap::new();
    valid_suites.insert(
        "pr_smoke".to_owned(),
        JsonValue::Array(vec![
            JsonValue::string("smoke-open"),
            JsonValue::string("smoke-stage2"),
        ]),
    );
    valid_suites.insert(
        "full_adr".to_owned(),
        JsonValue::Array(vec![JsonValue::string("full-main")]),
    );
    valid_suites.insert(
        "holdout".to_owned(),
        JsonValue::Array(vec![JsonValue::string("holdout-main")]),
    );

    let mut valid_scenarios = BTreeMap::new();
    valid_scenarios.insert("smoke-open".to_owned(), make_scenario(false, false));
    valid_scenarios.insert("smoke-stage2".to_owned(), make_scenario(false, true));
    valid_scenarios.insert("full-main".to_owned(), make_scenario(true, true));
    valid_scenarios.insert("holdout-main".to_owned(), make_scenario(true, true));

    let valid_json = make_multi_doc(valid_suites.clone(), valid_scenarios.clone());
    let parsed =
        ThresholdsConfig::parse_str(&valid_json).expect("valid multi-suite thresholds must parse");
    assert_eq!(
        parsed
            .expected_scenarios_for_suite("pr_smoke")
            .expect("pr_smoke suite"),
        BTreeSet::from(["smoke-open", "smoke-stage2"])
    );
    assert_eq!(
        parsed
            .expected_scenarios_for_suite("full_adr")
            .expect("full_adr suite"),
        BTreeSet::from(["full-main"])
    );
    assert_eq!(
        parsed
            .expected_scenarios_for_suite("holdout")
            .expect("holdout suite"),
        BTreeSet::from(["holdout-main"])
    );

    // 1. Unknown suite key rejected.
    let mut bad_suite_key = valid_suites.clone();
    bad_suite_key.insert(
        "custom".to_owned(),
        JsonValue::Array(vec![JsonValue::string("smoke-open")]),
    );
    let err = ThresholdsConfig::parse_str(&make_multi_doc(bad_suite_key, valid_scenarios.clone()))
        .expect_err("unknown suite key must fail");
    assert!(err.to_string().contains("unsupported suite 'custom'"));

    // 2. Empty suites object rejected.
    let err =
        ThresholdsConfig::parse_str(&make_multi_doc(BTreeMap::new(), valid_scenarios.clone()))
            .expect_err("empty suites map must fail");
    assert!(err.to_string().contains("must declare at least one suite"));

    // 3. Duplicate scenario within same suite rejected.
    let mut dup_same = valid_suites.clone();
    dup_same.insert(
        "full_adr".to_owned(),
        JsonValue::Array(vec![
            JsonValue::string("full-main"),
            JsonValue::string("full-main"),
        ]),
    );
    let err = ThresholdsConfig::parse_str(&make_multi_doc(dup_same, valid_scenarios.clone()))
        .expect_err("duplicate scenario inside suite must fail");
    assert!(err.to_string().contains("duplicate scenario 'full-main'"));

    // 4. Duplicate scenario across two suites rejected.
    let mut dup_cross = valid_suites.clone();
    dup_cross.insert(
        "holdout".to_owned(),
        JsonValue::Array(vec![
            JsonValue::string("holdout-main"),
            JsonValue::string("full-main"),
        ]),
    );
    let err = ThresholdsConfig::parse_str(&make_multi_doc(dup_cross, valid_scenarios.clone()))
        .expect_err("scenario assigned to two suites must fail");
    assert!(err.to_string().contains("already assigned to suite"));

    // 5. Unknown scenario referenced in suites rejected.
    let mut unknown_ref = valid_suites.clone();
    unknown_ref.insert(
        "pr_smoke".to_owned(),
        JsonValue::Array(vec![
            JsonValue::string("smoke-open"),
            JsonValue::string("smoke-stage2"),
            JsonValue::string("ghost-scenario"),
        ]),
    );
    let err = ThresholdsConfig::parse_str(&make_multi_doc(unknown_ref, valid_scenarios.clone()))
        .expect_err("unknown scenario in suites must fail");
    assert!(
        err.to_string()
            .contains("unknown scenario 'ghost-scenario'")
    );

    // 6. Unassigned scenario in thresholds.scenarios rejected.
    let mut extra_scen = valid_scenarios.clone();
    extra_scen.insert("orphan-scenario".to_owned(), make_scenario(false, true));
    let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), extra_scen))
        .expect_err("unassigned scenario in thresholds.scenarios must fail");
    assert!(
        err.to_string()
            .contains("orphan-scenario: scenario is not assigned to any suite")
    );

    // 7. Per-suite active dimension coverage enforced independently:
    //    removing edit_cost from holdout fails even though pr_smoke & full_adr cover it.
    let mut missing_dim_scens = valid_scenarios.clone();
    missing_dim_scens.insert("holdout-main".to_owned(), make_scenario(true, false));
    let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), missing_dim_scens))
        .expect_err("holdout missing active Stage 2 dimensions must fail");
    assert!(
        err.to_string()
            .contains("suites.holdout: suite is missing active dimension")
    );

    // 8. full_adr and holdout scenarios must include dual profile.
    let mut missing_dual_full = valid_scenarios.clone();
    missing_dual_full.insert("full-main".to_owned(), make_scenario(false, true));
    let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), missing_dual_full))
        .expect_err("full_adr scenario missing dual profile must fail");
    assert!(
        err.to_string()
            .contains("missing required link profile 'dual' for suite 'full_adr'")
    );

    let mut missing_dual_holdout = valid_scenarios.clone();
    missing_dual_holdout.insert("holdout-main".to_owned(), make_scenario(false, true));
    let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites, missing_dual_holdout))
        .expect_err("holdout scenario missing dual profile must fail");
    assert!(
        err.to_string()
            .contains("missing required link profile 'dual' for suite 'holdout'")
    );
}

#[test]
fn multi_suite_compare_scopes_scenarios_by_suite_and_enforces_exact_parity() {
    // Reuse the Stage 2 suite report builder to construct two suites
    // (`pr_smoke` with 2 profiles, `full_adr` with 3 profiles) inside a
    // single thresholds document declaring `"suites"`.
    let seeds_smoke: Vec<u64> = (1000..=1004).collect();
    let raw_report = build_stage2_suite_report_json(
        &seeds_smoke,
        &[200_000_000; 5],
        &[10_000_000_000; 5],
        &[[100, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        "objects_pre_sharding",
    );
    let parsed_raw = JsonValue::parse(&raw_report).expect("valid synthetic stage2 report");
    let raw_scens = parsed_raw.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap();
    let open_direct_rep = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap()["opening_speed"]
        .clone();
    let dur_direct_rep = raw_scens["stage2-departures"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap()["durability"]
        .clone();
    let hc_direct_rep = raw_scens["stage2-departures"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap()["hosting_cost"]
        .clone();
    let edit_direct_rep = raw_scens["stage2-edits"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap()["edit_cost"]
        .clone();
    let safety_template = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["safety_invariants"]
        .clone();
    let fps_template = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["trace_fingerprints"]
        .clone();

    let make_rep_profile = || {
        let nya = || {
            let mut m = BTreeMap::new();
            m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
            JsonValue::Object(m)
        };
        let mut dims = BTreeMap::new();
        dims.insert("attack_survival".to_owned(), nya());
        dims.insert("durability".to_owned(), dur_direct_rep.clone());
        dims.insert("ease_of_use".to_owned(), nya());
        dims.insert("edit_cost".to_owned(), edit_direct_rep.clone());
        dims.insert("fairness".to_owned(), nya());
        dims.insert("hosting_cost".to_owned(), hc_direct_rep.clone());
        dims.insert("opening_speed".to_owned(), open_direct_rep.clone());
        dims.insert("privacy".to_owned(), nya());
        let mut entry = BTreeMap::new();
        entry.insert("dimensions".to_owned(), JsonValue::Object(dims));
        entry.insert("safety_invariants".to_owned(), safety_template.clone());
        entry.insert("trace_fingerprints".to_owned(), fps_template.clone());
        JsonValue::Object(entry)
    };
    let make_rep_suite = |suite_name: &str, scenario_names: &[&str], profiles: &[&str]| {
        let mut scens = BTreeMap::new();
        for &sname in scenario_names {
            let mut pmap = BTreeMap::new();
            for &pname in profiles {
                pmap.insert(pname.to_owned(), make_rep_profile());
            }
            scens.insert(sname.to_owned(), JsonValue::Object(pmap));
        }
        let mut prov = parsed_raw.as_object().unwrap()["provenance"]
            .as_object()
            .unwrap()
            .clone();
        prov.insert("suite".to_owned(), JsonValue::string(suite_name));
        let mut root = BTreeMap::new();
        root.insert("non_simulated_refs".to_owned(), JsonValue::Array(vec![]));
        root.insert("provenance".to_owned(), JsonValue::Object(prov));
        root.insert("scenarios".to_owned(), JsonValue::Object(scens));
        root.insert(
            "schema_version".to_owned(),
            JsonValue::uint(SCORECARD_SCHEMA_VERSION),
        );
        let txt = JsonValue::Object(root).to_canonical_pretty().unwrap();
        ParsedScorecardReport::parse_str(&txt).expect("synthetic suite report parses")
    };

    // Build matching multi-suite thresholds JSON (`pr_smoke` + `full_adr`).
    let base_cfg = JsonValue::parse(stage2_focused_thresholds_json()).expect("valid fixture");
    let base_scenarios = base_cfg.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap();
    let make_thr_profile = || {
        let mut m = BTreeMap::new();
        m.insert(
            "opening_speed".to_owned(),
            base_scenarios["stage1-opening-speed"].as_object().unwrap()["direct"]
                .as_object()
                .unwrap()["opening_speed"]
                .clone(),
        );
        m.insert(
            "durability".to_owned(),
            base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
                .as_object()
                .unwrap()["durability"]
                .clone(),
        );
        m.insert(
            "hosting_cost".to_owned(),
            base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
                .as_object()
                .unwrap()["hosting_cost"]
                .clone(),
        );
        m.insert(
            "edit_cost".to_owned(),
            base_scenarios["stage2-edits"].as_object().unwrap()["direct"]
                .as_object()
                .unwrap()["edit_cost"]
                .clone(),
        );
        JsonValue::Object(m)
    };
    let make_thr_scen = |profiles: &[&str]| {
        let mut p = BTreeMap::new();
        for &pname in profiles {
            p.insert(pname.to_owned(), make_thr_profile());
        }
        JsonValue::Object(p)
    };
    let mut suites = BTreeMap::new();
    suites.insert(
        "pr_smoke".to_owned(),
        JsonValue::Array(vec![JsonValue::string("smoke-s")]),
    );
    suites.insert(
        "full_adr".to_owned(),
        JsonValue::Array(vec![JsonValue::string("full-s")]),
    );
    let mut scens = BTreeMap::new();
    scens.insert("smoke-s".to_owned(), make_thr_scen(&["direct", "tor"]));
    scens.insert(
        "full-s".to_owned(),
        make_thr_scen(&["direct", "tor", "dual"]),
    );
    let mut root = base_cfg.as_object().unwrap().clone();
    root.insert("suites".to_owned(), JsonValue::Object(suites));
    root.insert("scenarios".to_owned(), JsonValue::Object(scens));
    let thresholds =
        ThresholdsConfig::parse_str(&JsonValue::Object(root).to_canonical_pretty().unwrap())
            .expect("multi-suite thresholds parse");

    // 1. Comparing pr_smoke evaluates only smoke-s across direct & tor.
    let smoke_rep = make_rep_suite("pr_smoke", &["smoke-s"], &["direct", "tor"]);
    let smoke_cmp = compare_scorecards(
        &smoke_rep,
        &smoke_rep,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("pr_smoke compare must succeed");
    assert!(smoke_cmp.passed);
    assert!(
        smoke_cmp
            .metric_rows
            .iter()
            .all(|r| r.scenario == "smoke-s")
    );
    assert_eq!(smoke_cmp.invariant_checks.len(), 2);

    // 2. Comparing full_adr evaluates only full-s across direct, tor, and dual.
    let full_rep = make_rep_suite("full_adr", &["full-s"], &["direct", "tor", "dual"]);
    let full_cmp = compare_scorecards(&full_rep, &full_rep, &thresholds, CompareOptions::default())
        .expect("full_adr compare must succeed");
    assert!(full_cmp.passed);
    assert!(full_cmp.metric_rows.iter().all(|r| r.scenario == "full-s"));
    assert_eq!(full_cmp.invariant_checks.len(), 3);

    // 3. Undeclared suite in candidate is rejected.
    let holdout_rep = make_rep_suite("holdout", &["full-s"], &["direct", "tor", "dual"]);
    let err = compare_scorecards(
        &holdout_rep,
        &holdout_rep,
        &thresholds,
        CompareOptions::default(),
    )
    .expect_err("undeclared suite must be rejected");
    assert!(err.to_string().contains("does not declare suite 'holdout'"));

    // 4. Cross-suite scenario leakage in candidate is rejected.
    let leaked_smoke = make_rep_suite("pr_smoke", &["smoke-s", "full-s"], &["direct", "tor"]);
    let err = compare_scorecards(
        &smoke_rep,
        &leaked_smoke,
        &thresholds,
        CompareOptions::default(),
    )
    .expect_err("scenario from another suite must be rejected");
    assert!(
        err.to_string()
            .contains("does not belong to suite 'pr_smoke'")
    );

    // 5. Missing required dual profile in full_adr candidate is rejected.
    let missing_dual = make_rep_suite("full_adr", &["full-s"], &["direct", "tor"]);
    let err = compare_scorecards(
        &full_rep,
        &missing_dual,
        &thresholds,
        CompareOptions::default(),
    )
    .expect_err("full_adr candidate missing dual profile must be rejected");
    assert!(
        err.to_string()
            .contains("missing required ADR 0008 link profile 'dual'")
    );
}
