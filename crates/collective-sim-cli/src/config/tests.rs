use std::path::Path;

use collective_host::RetireMode;
use collective_runtime::DurationNs;
use collective_sim::{DropRate, NetworkProfile};
use collective_transport::ReachabilityMode;

use super::*;

#[test]
fn parses_direct_and_tor_profiles_and_resolves_cohorts() {
    let direct_json = r#"{
        "schema_version": 1,
        "name": "direct",
        "transport_mode": "direct",
        "default_cohort": "broadband",
        "cohorts": {
            "broadband": { "preset": "home_broadband" },
            "fiber": { "preset": "institutional_fiber" },
            "nat_home": { "preset": "home_broadband", "reachability": "nat_restricted" }
        }
    }"#;
    let direct = LinkProfileConfig::parse_str(direct_json).expect("valid direct profile");
    let (p_bb, r_bb) = direct.resolve_cohort(None, None).expect("default cohort");
    assert_eq!(p_bb, NetworkProfile::home_broadband());
    assert_eq!(r_bb, ReachabilityMode::PublicDirect);

    let (_, r_nat) = direct
        .resolve_cohort(Some("nat_home"), None)
        .expect("nat cohort");
    assert_eq!(r_nat, ReachabilityMode::NatRestricted);

    let tor_json = r#"{
        "schema_version": 1,
        "name": "tor",
        "transport_mode": "tor",
        "default_link": { "preset": "home_broadband" },
        "tor_circuit": {
            "preset": "standard",
            "circuit_setup_delay_ms": 400,
            "base_rtt_ms": 250
        }
    }"#;
    let tor = LinkProfileConfig::parse_str(tor_json).expect("valid tor profile");
    let (p_tor, r_tor) = tor.resolve_cohort(None, None).expect("tor default");
    assert!(p_tor.can_dial_tor());
    assert!(!p_tor.can_dial_direct());
    assert_eq!(r_tor, ReachabilityMode::TorEnabled);
}

#[test]
fn validates_windows_and_eligibility_boundary() {
    let windows = ScenarioWindows {
        warmup: DurationNs::from_millis(1_000),
        measurement: DurationNs::from_millis(10_000),
        read_timeout: DurationNs::from_millis(2_000),
    };
    assert!(!windows.is_read_eligible(999_999_999));
    assert!(windows.is_read_eligible(1_000_000_000));
    assert!(windows.is_read_eligible(9_000_000_000));
    assert!(!windows.is_read_eligible(9_000_000_001));
}

#[test]
fn rejects_unknown_schema_version_and_unknown_fields() {
    let bad_ver = r#"{"schema_version": 99, "name": "direct", "transport_mode": "direct", "default_link": {"preset": "ideal"}}"#;
    assert!(LinkProfileConfig::parse_str(bad_ver).is_err());

    let unknown_key = r#"{"schema_version": 1, "name": "direct", "transport_mode": "direct", "default_link": {"preset": "ideal"}, "typo": true}"#;
    assert!(LinkProfileConfig::parse_str(unknown_key).is_err());
}

#[test]
fn defaults_reader_initial_cache_to_root_only_and_supports_explicit_empty() {
    let base = r#"{
        "schema_version": 1,
        "name": "cache-default-check",
        "windows": { "warmup_ms": 0, "measurement_ms": 5000, "read_timeout_ms": 1000 },
        "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
        "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
        "workload": { "requests": [{ "at_ms": 0, "reader_host": 1, "book": "T", "page": 1 }] }
    }"#;
    let parsed = ScenarioManifest::parse_str(base).expect("valid default scenario");
    assert_eq!(
        parsed.hosts.reader_initial_cache,
        ReaderInitialCache::RootOnly
    );

    let explicit_empty = r#"{
        "schema_version": 1,
        "name": "cache-empty-check",
        "windows": { "warmup_ms": 0, "measurement_ms": 5000, "read_timeout_ms": 1000 },
        "hosts": { "count": 2, "storage_budget_bytes": 1048576, "reader_initial_cache": "empty" },
        "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
        "workload": { "requests": [{ "at_ms": 0, "reader_host": 1, "book": "T", "page": 1 }] }
    }"#;
    let parsed_empty =
        ScenarioManifest::parse_str(explicit_empty).expect("valid explicit empty scenario");
    assert_eq!(
        parsed_empty.hosts.reader_initial_cache,
        ReaderInitialCache::Empty
    );
}

#[test]
fn periodic_workload_handles_full_u64_range_without_overflow() {
    let unbounded_full_range = r#"{
        "schema_version": 1,
        "name": "periodic-u64-max-unbounded",
        "windows": {
            "warmup_ns": 0,
            "measurement_ns": 18446744073709551615,
            "read_timeout_ns": 1000
        },
        "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
        "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
        "workload": {
            "periodic": {
                "interval_ns": 1,
                "start_ns": 0,
                "end_ns": 18446744073709551615
            }
        }
    }"#;
    let err = ScenarioManifest::parse_str(unbounded_full_range)
        .expect_err("unbounded full u64 periodic range must be rejected without overflowing");
    assert!(
        err.to_string().contains("18446744073709551616"),
        "expected exact u128 read count in error, got: {err}"
    );

    let bounded_full_range = r#"{
        "schema_version": 1,
        "name": "periodic-u64-max-bounded",
        "windows": {
            "warmup_ns": 0,
            "measurement_ns": 18446744073709551615,
            "read_timeout_ns": 1000
        },
        "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
        "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
        "workload": {
            "periodic": {
                "interval_ns": 1,
                "start_ns": 0,
                "end_ns": 18446744073709551615,
                "max_reads": 5
            }
        }
    }"#;
    let parsed = ScenarioManifest::parse_str(bounded_full_range)
        .expect("full u64 periodic range with small max_reads must parse cleanly");
    let periodic = parsed
        .workload
        .expect("workload present")
        .periodic
        .expect("periodic workload present");
    assert_eq!(periodic.start_ns, 0);
    assert_eq!(periodic.end_ns, u64::MAX);
    assert_eq!(periodic.interval_ns, 1);
    assert_eq!(periodic.max_reads, Some(5));
}

#[test]
fn dag_and_collection_are_mutually_exclusive_and_stage2_blocks_parse_and_validate() {
    // 1. Both collection and dag -> rejected.
    let both = r#"{
        "schema_version": 1,
        "name": "both-datasets",
        "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }] },
        "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 4096 },
        "replication": { "k_target": 3 }
    }"#;
    assert!(ScenarioManifest::parse_str(both).is_err());

    // 2. Neither collection nor dag -> rejected.
    let neither = r#"{
        "schema_version": 1,
        "name": "no-dataset",
        "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "replication": { "k_target": 3 }
    }"#;
    assert!(ScenarioManifest::parse_str(neither).is_err());

    // 3. DAG without workload AND without Stage 2 blocks -> rejected.
    let no_work = r#"{
        "schema_version": 1,
        "name": "no-workload-no-stage2",
        "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 4096 }
    }"#;
    assert!(ScenarioManifest::parse_str(no_work).is_err());

    // 4. Full Stage 2 DAG manifest without workload succeeds and defaults
    //    reader_initial_cache to Empty when replication is active.
    let full_stage2 = r#"{
        "schema_version": 1,
        "name": "stage2-dag-full",
        "windows": { "warmup_ms": 5000, "measurement_ms": 60000 },
        "hosts": { "count": 10, "storage_budget_bytes": 10485760 },
        "dag": {
            "depth": 2,
            "fan_out": 4,
            "min_leaf_bytes": 4096,
            "max_leaf_bytes": 262144,
            "publish_mode": "keyed_envelope",
            "pin_published_roots": true,
            "publisher_hosts": [0]
        },
        "replication": {
            "k_target": 3,
            "reconcile_interval_ms": 2000,
            "host_budgets": { "1": 20971520 },
            "warmup_convergence_ms": 5000
        },
        "sleep_outages": [
            {
                "fraction_bps": 2000,
                "sleep_at_ms": 8000,
                "duration_ms": 4000,
                "repeat_interval_ms": 10000,
                "stagger_max_ms": 500
            }
        ],
        "edits": [
            {
                "at_ms": 10000,
                "convergence_deadline_ms": 10000,
                "leaf_index": 3,
                "mutation": "in_place"
            },
            {
                "at_ms": 25000,
                "convergence_deadline_ms": 10000,
                "subtree_prefix": [0],
                "mutation": "prepend_insert",
                "insert_bytes": 128
            }
        ],
        "edition_retirements": [
            {
                "at_ms": 38000,
                "edition": 0,
                "mode": "unpin_only",
                "grace_period_ms": 2000
            }
        ],
        "departures": [
            {
                "at_ms": 42000,
                "repair_horizon_ms": 20000,
                "fraction": 0.3,
                "include_original_publisher": true
            }
        ]
    }"#;
    let parsed = ScenarioManifest::parse_str(full_stage2).expect("valid Stage 2 manifest");
    assert!(parsed.workload.is_none());
    assert_eq!(parsed.hosts.reader_initial_cache, ReaderInitialCache::Empty);
    assert_eq!(
        parsed.hosts.honest_hosts[1].storage_budget_bytes,
        20_971_520
    );
    let dag = parsed.dag().expect("dag dataset");
    assert_eq!(dag.leaf_count, 16);
    assert_eq!(dag.min_leaf_bytes, 4096);
    assert_eq!(dag.max_leaf_bytes, 262_144);
    assert_eq!(dag.publish_mode, FixturePublishMode::KeyedEnvelope);
    assert_eq!(parsed.edits.len(), 2);
    assert_eq!(parsed.edition_retirements.len(), 1);
    assert_eq!(parsed.edition_retirements[0].mode, RetireMode::UnpinOnly);
    assert_eq!(parsed.edition_retirements[0].grace_period_ns, 2_000_000_000);
    assert_eq!(parsed.departures.len(), 1);
    assert_eq!(
        parsed.departures[0].selection,
        HostSelectionSpec::Fraction {
            fraction_bps: 3000,
            include_original_publisher: true
        }
    );

    // 5. Quiet edit window rejects overlapping reader traffic unless explicitly overridden.
    let overlapping_read = r#"{
        "schema_version": 1,
        "name": "edit-overlap-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "workload": {
            "requests": [{ "at_ms": 7000, "reader_host": 1, "leaf_index": 1 }]
        }
    }"#;
    let err = ScenarioManifest::parse_str(overlapping_read)
        .expect_err("read inside quiet edit window must be rejected");
    assert!(err.to_string().contains("quiet edit window"));

    // 6. Retiring an edition before its edit timestamp is rejected.
    let early_retire = r#"{
        "schema_version": 1,
        "name": "early-retire",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 10000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "edition_retirements": [{ "at_ms": 9000, "edition": 1 }]
    }"#;
    assert!(ScenarioManifest::parse_str(early_retire).is_err());

    // 7. Committed calibrated dual.json loads and resolves all cohorts cleanly.
    let dual_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");
    let dual = LoadedLinkProfile::from_path(&dual_path).expect("load scenarios/profiles/dual.json");
    assert_eq!(dual.config.name, "dual");
    let (p_fiber, r_fiber) = dual.config.resolve_cohort(Some("fiber"), None).unwrap();
    assert!(p_fiber.can_dial_direct() && p_fiber.can_dial_tor());
    assert_eq!(r_fiber, ReachabilityMode::TorEnabled);
    let (p_dir, r_dir) = dual.config.resolve_cohort(Some("direct"), None).unwrap();
    assert!(p_dir.can_dial_direct() && !p_dir.can_dial_tor());
    assert_eq!(r_dir, ReachabilityMode::PublicDirect);
    let (p_nat, r_nat) = dual
        .config
        .resolve_cohort(Some("nat_broadband"), None)
        .unwrap();
    assert!(p_nat.can_dial_direct() && !p_nat.can_dial_tor());
    assert_eq!(r_nat, ReachabilityMode::NatRestricted);
    let (p_tor, r_tor) = dual.config.resolve_cohort(Some("tor"), None).unwrap();
    assert!(!p_tor.can_dial_direct() && p_tor.can_dial_tor());
    assert_eq!(r_tor, ReachabilityMode::TorEnabled);
}

#[test]
fn rejects_edits_with_k_target_below_two_overlapping_edit_windows_and_in_flight_reads() {
    // 1. ADR 0008 Dimension 4 requires effective k_target >= 2 for edits.
    let edit_k1 = r#"{
        "schema_version": 1,
        "name": "edit-k1-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "replication": { "k_target": 1 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }]
    }"#;
    let err =
        ScenarioManifest::parse_str(edit_k1).expect_err("edits with k_target = 1 must be rejected");
    assert!(err.to_string().contains("k_target >= 2"));

    // 2. Simultaneous and partially overlapping edit windows are rejected.
    let simultaneous_edits = r#"{
        "schema_version": 1,
        "name": "simultaneous-edits-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [
            { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 0 },
            { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 1 }
        ]
    }"#;
    let err = ScenarioManifest::parse_str(simultaneous_edits)
        .expect_err("simultaneous edits must be rejected");
    assert!(err.to_string().contains("overlaps preceding edit window"));

    let partial_overlap_edits = r#"{
        "schema_version": 1,
        "name": "overlap-edits-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [
            { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 0 },
            { "at_ms": 8000, "convergence_deadline_ms": 4000, "leaf_index": 1 }
        ]
    }"#;
    assert!(ScenarioManifest::parse_str(partial_overlap_edits).is_err());

    // 3. Quiet edit window rejects explicit, periodic, and random reads
    // whose read_timeout extends into [t_edit, t_edit + W_edit_max].
    let pre_window_request = r#"{
        "schema_version": 1,
        "name": "in-flight-request-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "workload": {
            "requests": [{ "at_ms": 4000, "reader_host": 1, "leaf_index": 1 }]
        }
    }"#;
    let err = ScenarioManifest::parse_str(pre_window_request)
        .expect_err("request active across t_edit must be rejected");
    assert!(err.to_string().contains("read_timeout"));

    let pre_window_periodic = r#"{
        "schema_version": 1,
        "name": "in-flight-periodic-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "workload": {
            "periodic": { "start_ms": 1000, "end_ms": 3500, "interval_ms": 500, "reader_hosts": [1] }
        }
    }"#;
    assert!(ScenarioManifest::parse_str(pre_window_periodic).is_err());

    let pre_window_random = r#"{
        "schema_version": 1,
        "name": "in-flight-random-reject",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "workload": {
            "random": { "start_ms": 1000, "end_ms": 3000, "count": 2, "reader_hosts": [1] }
        }
    }"#;
    assert!(ScenarioManifest::parse_str(pre_window_random).is_err());

    // Strictly cleared before t_edit (end + read_timeout < t_edit) is accepted.
    let cleared_before_edit = r#"{
        "schema_version": 1,
        "name": "cleared-before-edit-ok",
        "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
        "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
        "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
        "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
        "workload": {
            "requests": [{ "at_ms": 2999, "reader_host": 1, "leaf_index": 1 }]
        }
    }"#;
    assert!(ScenarioManifest::parse_str(cleared_before_edit).is_ok());
}

#[test]
fn dag_sharing_validates_explicit_and_parameterized_configs_and_rejects_invalid_shapes() {
    let wrap = |dag_body: &str| {
        format!(
            r#"{{
                "schema_version": 1,
                "name": "sharing-validation-check",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 10000 }},
                "hosts": {{ "count": 3, "storage_budget_bytes": 1048576 }},
                "dag": {{ {dag_body} }},
                "replication": {{ "enabled": false, "k_target": 2 }}
            }}"#
        )
    };

    // 1. Omitted or null sharing leaves tree default unchanged (None).
    let default_tree = ScenarioManifest::parse_str(&wrap(
        r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024"#,
    ))
    .expect("default tree parses");
    assert!(default_tree.dag().unwrap().sharing.is_none());

    let null_sharing = ScenarioManifest::parse_str(&wrap(
        r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024, "sharing": null"#,
    ))
    .expect("null sharing parses");
    assert!(null_sharing.dag().unwrap().sharing.is_none());

    // 2. Valid small explicit shared-leaf + shared-subtree fixture.
    let explicit_ok = ScenarioManifest::parse_str(&wrap(
        r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024,
           "publish_mode": "keyed",
           "sharing": {
               "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }],
               "shared_leaves": [{ "source": 0, "targets": [6] }],
               "max_fan_in": 4
           }"#,
    ))
    .expect("valid explicit sharing parses");
    let sh = explicit_ok
        .dag()
        .unwrap()
        .sharing
        .as_ref()
        .expect("sharing present");
    assert!(!sh.uses_rng());
    assert_eq!(sh.shared_subtrees.len(), 1);
    assert_eq!(sh.shared_leaves.len(), 1);
    assert_eq!(sh.max_fan_in, 4);

    // 3. Valid highly shared parameterized ADR 0014 workload.
    let param_ok = ScenarioManifest::parse_str(&wrap(
        r#""depth": 3, "fan_out": 4, "leaf_count": 64, "min_leaf_bytes": 4096, "max_leaf_bytes": 16384,
           "publish_mode": "keyed_envelope",
           "sharing": {
               "subtree_share_bps": 5000,
               "subtree_depth": 2,
               "leaf_share_bps": 5000,
               "max_fan_in": 4
           }"#,
    ))
    .expect("valid parameterized sharing parses");
    let psh = param_ok
        .dag()
        .unwrap()
        .sharing
        .as_ref()
        .expect("param sharing present");
    assert!(psh.uses_rng());
    assert_eq!(psh.subtree_depth, Some(2));
    assert_eq!(psh.subtree_share_bps, 5000);
    assert_eq!(psh.leaf_share_bps, 5000);

    // 4. Exhaustive invalid sharing configurations must fail explicitly.
    let invalid_cases: &[(&str, &str)] = &[
        (
            "depth 0 sharing",
            r#""depth": 0, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000 }"#,
        ),
        (
            "depth 1 sharing",
            r#""depth": 1, "fan_out": 4, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [1] }] }"#,
        ),
        (
            "depth 2 subtree sharing",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0], "targets": [[1]] }] }"#,
        ),
        (
            "depth 2 parameterized subtree sharing",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000 }"#,
        ),
        (
            "empty sharing object",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": {}"#,
        ),
        (
            "unknown key in sharing",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "bogus": 1 }"#,
        ),
        (
            "max_fan_in below 2",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "max_fan_in": 1 }"#,
        ),
        (
            "max_fan_in above ceiling",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "max_fan_in": 65 }"#,
        ),
        (
            "leaf rule exceeds max_fan_in",
            r#""depth": 2, "fan_out": 3, "leaf_count": 9, "leaf_bytes": 1024, "sharing": { "max_fan_in": 2, "shared_leaves": [{ "source": 0, "targets": [3, 6] }] }"#,
        ),
        (
            "subtree rule exceeds max_fan_in",
            r#""depth": 3, "fan_out": 3, "leaf_count": 27, "leaf_bytes": 1024, "sharing": { "max_fan_in": 2, "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0], [2, 0]] }] }"#,
        ),
        (
            "empty leaf targets",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [] }] }"#,
        ),
        (
            "empty subtree targets",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [] }] }"#,
        ),
        (
            "same parent branch for leaf sharing",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [1] }] }"#,
        ),
        (
            "two leaf targets in same parent branch",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [2, 3] }] }"#,
        ),
        (
            "same parent branch for subtree sharing",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[0, 1]] }] }"#,
        ),
        (
            "duplicate leaf source across rules",
            r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [3] }, { "source": 0, "targets": [6] }] }"#,
        ),
        (
            "duplicate leaf target across rules",
            r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [6] }, { "source": 3, "targets": [6] }] }"#,
        ),
        (
            "chained leaf alias",
            r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [3] }, { "source": 3, "targets": [6] }] }"#,
        ),
        (
            "chained subtree alias",
            r#""depth": 3, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0]] }, { "source": [1, 0], "targets": [[2, 0]] }] }"#,
        ),
        (
            "partial subtree span mismatch",
            r#""depth": 3, "fan_out": 2, "leaf_count": 5, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0]] }] }"#,
        ),
        (
            "mismatched subtree target depth",
            r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0, 0]] }] }"#,
        ),
        (
            "root-level depth-1 subtree prefix",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0], "targets": [[1]] }] }"#,
        ),
        (
            "nested subtree target inside target",
            r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }, { "source": [0, 0, 0], "targets": [[1, 0, 1]] }] }"#,
        ),
        (
            "subtree source inside subtree target",
            r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }, { "source": [1, 0, 0], "targets": [[1, 1, 0]] }] }"#,
        ),
        (
            "leaf target inside subtree target",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }], "shared_leaves": [{ "source": 0, "targets": [4] }] }"#,
        ),
        (
            "leaf source inside subtree target",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }], "shared_leaves": [{ "source": 4, "targets": [6] }] }"#,
        ),
        (
            "leaf_share_bps above 10000",
            r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 10001 }"#,
        ),
        (
            "subtree_share_bps above 10000",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 10001 }"#,
        ),
        (
            "subtree_depth without subtree_share_bps",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "subtree_depth": 2 }"#,
        ),
        (
            "subtree_depth out of bounds",
            r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000, "subtree_depth": 1 }"#,
        ),
        (
            "parameterized subtree sharing with only 1 parent having full subtrees",
            r#""depth": 3, "fan_out": 2, "leaf_count": 5, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000 }"#,
        ),
        (
            "parameterized leaf sharing with only 1 parent branch",
            r#""depth": 2, "fan_out": 4, "leaf_count": 4, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000 }"#,
        ),
        (
            "combined parameterized subtree + leaf sharing leaving < 2 guaranteed leaf parents",
            r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024,
               "sharing": {
                   "shared_leaves": [
                       { "source": 0, "targets": [6] },
                       { "source": 1, "targets": [7] }
                   ],
                   "subtree_share_bps": 5000,
                   "leaf_share_bps": 5000
               }"#,
        ),
        (
            "public mode explicit leaf sharing collapsing two canonical branches",
            r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
               "publish_mode": "public",
               "sharing": {
                   "shared_leaves": [
                       { "source": 0, "targets": [2] },
                       { "source": 1, "targets": [3] }
                   ]
               }"#,
        ),
        (
            "public mode mixed subtree + leaf sharing collapsing branches above max_fan_in",
            r#""depth": 4, "fan_out": 2, "leaf_count": 16, "leaf_bytes": 1024,
               "publish_mode": "public",
               "sharing": {
                   "max_fan_in": 2,
                   "shared_subtrees": [{ "source": [0, 0, 0], "targets": [[1, 0, 0]] }],
                   "shared_leaves": [
                       { "source": 0, "targets": [4] },
                       { "source": 1, "targets": [5] }
                   ]
               }"#,
        ),
        (
            "public mode parameterized leaf sharing with no non-collapsing pair",
            r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
               "publish_mode": "public",
               "sharing": {
                   "shared_leaves": [{ "source": 0, "targets": [2] }],
                   "leaf_share_bps": 5000
               }"#,
        ),
        (
            "public mode short 1-byte leaf payloads cannot satisfy 729 leaf parents under max_fan_in 2",
            r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
               "publish_mode": "public",
               "sharing": {
                   "leaf_share_bps": 5000,
                   "max_fan_in": 2
               }"#,
        ),
    ];

    for (label, dag_body) in invalid_cases {
        assert!(
            ScenarioManifest::parse_str(&wrap(dag_body)).is_err(),
            "expected invalid sharing config '{label}' to fail explicitly"
        );
    }

    // The same short 1-byte payload shape IS valid in `keyed` mode (every
    // canonical leaf receives a distinct random ObjectKey and Cid) and in
    // unshared `public` mode (where sharing invariants are opt-in).
    assert!(
        ScenarioManifest::parse_str(&wrap(
            r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
               "publish_mode": "keyed",
               "sharing": {
                   "leaf_share_bps": 5000,
                   "max_fan_in": 2
               }"#,
        ))
        .is_ok()
    );
    assert!(
        ScenarioManifest::parse_str(&wrap(
            r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
               "publish_mode": "public""#,
        ))
        .is_ok()
    );

    // The same pure-leaf diamond IS valid in `keyed` mode because each
    // canonical branch receives a distinct random ObjectKey and Cid.
    assert!(
        ScenarioManifest::parse_str(&wrap(
            r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
               "publish_mode": "keyed",
               "sharing": {
                   "shared_leaves": [
                       { "source": 0, "targets": [2] },
                       { "source": 1, "targets": [3] }
                   ]
               }"#,
        ))
        .is_ok()
    );
}

#[test]
fn parses_resolves_and_validates_per_cohort_link_overrides() {
    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "cohort-override-test",
            "windows": { "warmup_ms": 1000, "measurement_ms": 5000 },
            "hosts": {
                "count": 4,
                "storage_budget_bytes": 1048576,
                "cohorts": [
                    {
                        "cohort": "fiber",
                        "count": 1
                    },
                    {
                        "cohort": "mobile",
                        "count": 2,
                        "max_jitter_ms": 180,
                        "drop_rate_bps": 450,
                        "mid_stream_drop_rate_ppm": 25000
                    },
                    {
                        "cohort": "broadband",
                        "count": 1,
                        "max_jitter_ns": 12500000,
                        "drop_rate_ppm": 5000,
                        "mid_stream_drop_rate_bps": 75
                    }
                ]
            },
            "dag": { "depth": 2, "fan_out": 2, "leaf_bytes": 512 },
            "replication": { "enabled": false, "k_target": 2 }
        }"#,
    )
    .expect("valid cohort overrides");

    assert_eq!(
        manifest.hosts.honest_hosts[0].link_overrides,
        CohortLinkOverrides::default()
    );
    assert_eq!(
        manifest.hosts.honest_hosts[1].link_overrides,
        CohortLinkOverrides {
            max_jitter: Some(DurationNs::from_millis(180)),
            drop_rate: Some(DropRate::from_basis_points(450)),
            mid_stream_drop_rate: Some(DropRate::from_ppm(25_000)),
        }
    );
    assert_eq!(
        manifest.hosts.honest_hosts[2].link_overrides,
        manifest.hosts.honest_hosts[1].link_overrides
    );
    assert_eq!(
        manifest.hosts.honest_hosts[3].link_overrides,
        CohortLinkOverrides {
            max_jitter: Some(DurationNs::from_nanos(12_500_000)),
            drop_rate: Some(DropRate::from_ppm(5_000)),
            mid_stream_drop_rate: Some(DropRate::from_basis_points(75)),
        }
    );

    let direct = LoadedLinkProfile::from_path(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scenarios/profiles/direct.json"
    )))
    .expect("direct profile");
    let tor = LoadedLinkProfile::from_path(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scenarios/profiles/tor.json"
    )))
    .expect("tor profile");
    let dual = LoadedLinkProfile::from_path(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scenarios/profiles/dual.json"
    )))
    .expect("dual profile");

    manifest.validate_against_profile(&direct.config).unwrap();
    manifest.validate_against_profile(&tor.config).unwrap();
    manifest.validate_against_profile(&dual.config).unwrap();

    // Omitting overrides yields identical resolved profile.
    let (base_fiber, base_reach) = direct.config.resolve_cohort(Some("fiber"), None).unwrap();
    let (ov_fiber, ov_reach) = direct
        .config
        .resolve_cohort_with_overrides(
            Some("fiber"),
            None,
            &manifest.hosts.honest_hosts[0].link_overrides,
        )
        .unwrap();
    assert_eq!(ov_fiber, base_fiber);
    assert_eq!(ov_reach, base_reach);

    // Mobile overrides alter only jitter/drop fields while preserving link bandwidth, RTT, and Tor circuit.
    let (base_mobile_tor, _) = tor.config.resolve_cohort(Some("mobile"), None).unwrap();
    let (ov_mobile_tor, ov_mobile_reach) = tor
        .config
        .resolve_cohort_with_overrides(
            Some("mobile"),
            None,
            &manifest.hosts.honest_hosts[1].link_overrides,
        )
        .unwrap();
    assert_eq!(ov_mobile_reach, ReachabilityMode::TorEnabled);
    match (base_mobile_tor, ov_mobile_tor) {
        (
            NetworkProfile::Tor {
                access_link: base_link,
                circuit: base_circuit,
            },
            NetworkProfile::Tor {
                access_link: ov_link,
                circuit: ov_circuit,
            },
        ) => {
            assert_eq!(ov_circuit, base_circuit);
            assert_eq!(ov_link.downlink_bps, base_link.downlink_bps);
            assert_eq!(ov_link.uplink_bps, base_link.uplink_bps);
            assert_eq!(ov_link.base_rtt, base_link.base_rtt);
            assert_eq!(ov_link.max_jitter, DurationNs::from_millis(180));
            assert_eq!(ov_link.drop_rate, DropRate::from_basis_points(450));
            assert_eq!(ov_link.mid_stream_drop_rate, DropRate::from_ppm(25_000));
        }
        other => panic!("expected Tor profiles, got {other:?}"),
    }

    // Invalid override combinations and out-of-range rates are rejected.
    let wrap_cohort = |extra_fields: &str| {
        format!(
            r#"{{
                "schema_version": 1,
                "name": "bad-cohort-override",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 5000 }},
                "hosts": {{
                    "count": 2,
                    "storage_budget_bytes": 1048576,
                    "cohorts": [{{ "cohort": "mobile", "count": 2, {extra_fields} }}]
                }},
                "dag": {{ "depth": 2, "fan_out": 2, "leaf_bytes": 512 }},
                "replication": {{ "enabled": false, "k_target": 2 }}
            }}"#
        )
    };
    for bad in [
        r#""max_jitter_ms": 10, "max_jitter_ns": 1000"#,
        r#""drop_rate_bps": 10, "drop_rate_ppm": 100"#,
        r#""mid_stream_drop_rate_bps": 10, "mid_stream_drop_rate_ppm": 100"#,
        r#""drop_rate_bps": 10001"#,
        r#""drop_rate_ppm": 1000001"#,
        r#""mid_stream_drop_rate_bps": 10001"#,
        r#""mid_stream_drop_rate_ppm": 1000001"#,
        r#""max_jitter_ms": 18446744073709551615"#,
        r#""drop_rate_bps": -1"#,
    ] {
        assert!(
            ScenarioManifest::parse_str(&wrap_cohort(bad)).is_err(),
            "expected invalid cohort override '{bad}' to be rejected"
        );
    }
}
