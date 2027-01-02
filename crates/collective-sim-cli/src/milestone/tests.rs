//! Unit tests for `collective-sim-cli record` and `collective-sim-cli history`.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::compare::{
    ALL_DIMENSIONS, DimensionRolloutSpec, DimensionStatus, MetricDirection, MetricStatus,
    MetricUnit,
};

use super::history::{
    HistoryOptions, LoadedMilestoneRecord, render_history_markdown, run_history_command,
};
use super::schema::HistoryThresholds;
use super::{
    DeltaKind, DeltaVsPrevious, MILESTONE_RECORD_KIND, MILESTONE_SCHEMA_VERSION, MeasurementState,
    MilestoneDimensionRecord, MilestoneError, MilestoneMetricRecord, MilestoneProfileRecord,
    MilestoneProfileSafety, MilestoneProvenance, MilestoneRecord, MilestoneReferences,
    MilestoneSafetySummary, MilestoneUnit, default_definition_id, derive_default_rebaseline_id,
    normalize_suite_name, validate_milestone_id,
};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path =
            std::env::temp_dir().join(format!("collective-milestone-unit-{label}-{pid}-{id}"));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn write(&self, rel: &str, content: &str) -> PathBuf {
        let full = self.path.join(rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent dir");
        }
        fs::write(&full, content.as_bytes()).expect("write temp file");
        full
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SHA_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const SHA_D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

fn rollout_dims(active_stage: u64) -> BTreeMap<String, DimensionRolloutSpec> {
    ALL_DIMENSIONS
        .iter()
        .map(|&(name, stage)| {
            let status = if stage <= active_stage {
                DimensionStatus::Active
            } else {
                DimensionStatus::NotYetActive
            };
            (name.to_owned(), DimensionRolloutSpec { stage, status })
        })
        .collect()
}

fn empty_dims() -> BTreeMap<String, MilestoneDimensionRecord> {
    ALL_DIMENSIONS
        .iter()
        .map(|&(name, _)| {
            (
                name.to_owned(),
                MilestoneDimensionRecord {
                    status: DimensionStatus::NotYetActive,
                    recovery_completed: None,
                    edit_converged: None,
                    metrics: BTreeMap::new(),
                },
            )
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn make_metric(
    direction: MetricDirection,
    unit: MilestoneUnit,
    definition_id: &str,
    rebaseline_id: &str,
    amendment: Option<&str>,
    measurement_state: MeasurementState,
    median: Option<f64>,
    worst: Option<f64>,
    floor: f64,
    worst_seed_floor: Option<f64>,
    target: f64,
    status: MetricStatus,
    delta_vs_previous: Option<DeltaVsPrevious>,
) -> MilestoneMetricRecord {
    MilestoneMetricRecord {
        direction,
        unit,
        definition_id: definition_id.to_owned(),
        rebaseline_id: rebaseline_id.to_owned(),
        amendment: amendment.map(str::to_owned),
        measurement_state,
        median,
        p25: median,
        p75: median,
        worst,
        censored: false,
        floor,
        worst_seed_floor,
        target,
        status,
        delta_vs_previous,
    }
}

#[allow(clippy::too_many_arguments)]
fn make_fixture_record(
    id: &str,
    title: &str,
    active_stage: u64,
    previous_id: Option<&str>,
    scenario_sha: &str,
    profile_direct_sha: &str,
    profile_tor_sha: &str,
    direct_dims: BTreeMap<String, MilestoneDimensionRecord>,
    tor_dims: BTreeMap<String, MilestoneDimensionRecord>,
    amendment_ref: Option<&str>,
) -> MilestoneRecord {
    let mut sc_shas = BTreeMap::new();
    sc_shas.insert(
        "stage2-edits-and-departures".to_owned(),
        scenario_sha.to_owned(),
    );
    let mut lp_shas = BTreeMap::new();
    lp_shas.insert("direct".to_owned(), profile_direct_sha.to_owned());
    lp_shas.insert("tor".to_owned(), profile_tor_sha.to_owned());

    let mut safety_profs = BTreeMap::new();
    let mut p_safety = BTreeMap::new();
    for p in ["direct", "tor"] {
        p_safety.insert(
            p.to_owned(),
            MilestoneProfileSafety {
                all_passed: true,
                corrupt_accepted_total: 0,
                storage_budget_violations_total: 0,
                pinned_eviction_total: 0,
                duplicate_seed_trace_check_passed: Some(true),
            },
        );
    }
    safety_profs.insert("stage2-edits-and-departures".to_owned(), p_safety);

    let mut profs = BTreeMap::new();
    profs.insert(
        "direct".to_owned(),
        MilestoneProfileRecord {
            scenario_manifest_sha256: scenario_sha.to_owned(),
            link_profile_sha256: profile_direct_sha.to_owned(),
            dimensions: direct_dims,
        },
    );
    profs.insert(
        "tor".to_owned(),
        MilestoneProfileRecord {
            scenario_manifest_sha256: scenario_sha.to_owned(),
            link_profile_sha256: profile_tor_sha.to_owned(),
            dimensions: tor_dims,
        },
    );
    let mut scenarios = BTreeMap::new();
    scenarios.insert("stage2-edits-and-departures".to_owned(), profs);

    MilestoneRecord {
        schema_version: MILESTONE_SCHEMA_VERSION,
        record_kind: MILESTONE_RECORD_KIND.to_owned(),
        milestone_id: id.to_owned(),
        title: title.to_owned(),
        active_stage,
        previous_milestone_id: previous_id.map(str::to_owned),
        notes: None,
        references: MilestoneReferences {
            adr: Some("ADR 0008".to_owned()),
            pr: None,
            amendment: amendment_ref.map(str::to_owned),
        },
        dimensions: rollout_dims(active_stage),
        provenance: MilestoneProvenance {
            simulator_version: "0.1.0".to_owned(),
            suite: "pr_smoke".to_owned(),
            scenario_manifest_sha256: scenario_sha.to_owned(),
            scenario_manifests_sha256: sc_shas,
            link_profile_sha256: profile_direct_sha.to_owned(),
            link_profiles_sha256: lp_shas,
            seed_set_id: "pr-smoke-v1".to_owned(),
            seeds: vec![1000, 1001, 1002, 1003, 1004],
            baseline_sha256: SHA_C.to_owned(),
            thresholds_sha256: SHA_D.to_owned(),
            rebaseline_id: None,
        },
        safety_invariants: MilestoneSafetySummary {
            all_passed: true,
            profiles: safety_profs,
        },
        scenarios,
    }
}

#[test]
fn validates_suite_names_and_milestone_ids() {
    assert_eq!(normalize_suite_name("smoke").unwrap(), "pr_smoke");
    assert_eq!(normalize_suite_name("pr_smoke").unwrap(), "pr_smoke");
    assert_eq!(normalize_suite_name("full").unwrap(), "full_adr");
    assert_eq!(normalize_suite_name("full_adr").unwrap(), "full_adr");
    assert_eq!(normalize_suite_name("holdout").unwrap(), "holdout");
    assert!(normalize_suite_name("unknown").is_err());

    assert!(validate_milestone_id("0001-stage1-baseline").is_ok());
    assert!(validate_milestone_id("0002_adr.0014").is_ok());
    assert!(validate_milestone_id("").is_err());
    assert!(validate_milestone_id(".hidden").is_err());
    assert!(validate_milestone_id("../escape").is_err());
    assert!(validate_milestone_id("has space").is_err());
}

#[test]
fn canonical_json_roundtrips_and_is_deterministic() {
    let rebaseline = derive_default_rebaseline_id(
        "0.1.0",
        SHA_A,
        SHA_B,
        "pr-smoke-v1",
        &[1000, 1001, 1002, 1003, 1004],
    );
    let mut dims = empty_dims();
    let mut opening = BTreeMap::new();
    opening.insert(
        "ttfp_p50_ms".to_owned(),
        make_metric(
            MetricDirection::LowerIsBetter,
            MilestoneUnit::Known(MetricUnit::Milliseconds),
            "opening_speed.ttfp_p50_ms.v1",
            &rebaseline,
            None,
            MeasurementState::Measured,
            Some(250.0),
            Some(260.0),
            285.0,
            None,
            100.0,
            MetricStatus::Pass,
            None,
        ),
    );
    dims.insert(
        "opening_speed".to_owned(),
        MilestoneDimensionRecord {
            status: DimensionStatus::Active,
            recovery_completed: None,
            edit_converged: None,
            metrics: opening,
        },
    );

    let rec = make_fixture_record(
        "0001-stage1-baseline",
        "Stage 1 baseline",
        2,
        None,
        SHA_A,
        SHA_B,
        SHA_C,
        dims.clone(),
        dims,
        None,
    );
    let json1 = rec.to_canonical_json().expect("serialize");
    let parsed = MilestoneRecord::parse_str(&json1).expect("parse");
    let json2 = parsed.to_canonical_json().expect("reserialize");
    assert_eq!(json1, json2);
    assert_eq!(rec, parsed);
}

#[test]
fn marks_boundaries_for_unit_change_formula_amendment_and_new_metric_without_misleading_deltas() {
    let seeds = [1000u64, 1001, 1002, 1003, 1004];
    let rb_direct = derive_default_rebaseline_id("0.1.0", SHA_A, SHA_B, "pr-smoke-v1", &seeds);
    let rb_tor = derive_default_rebaseline_id("0.1.0", SHA_A, SHA_C, "pr-smoke-v1", &seeds);

    let build_m1_dims = |rb: &str| {
        let mut dims = empty_dims();

        let mut opening = BTreeMap::new();
        opening.insert(
            "ttfp_p50_ms".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Milliseconds),
                "opening_speed.ttfp_p50_ms.v1",
                rb,
                None,
                MeasurementState::Measured,
                Some(260.0),
                Some(270.0),
                285.0,
                None,
                100.0,
                MetricStatus::Pass,
                None,
            ),
        );
        dims.insert(
            "opening_speed".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: None,
                edit_converged: None,
                metrics: opening,
            },
        );

        // Durability: measured zero (0.00%) under full_copy.v1
        let mut durability = BTreeMap::new();
        durability.insert(
            "data_loss_fraction".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Rate),
                "durability.data_loss_fraction.full_copy.v1",
                rb,
                None,
                MeasurementState::Measured,
                Some(0.0),
                Some(0.0),
                0.0,
                Some(0.0),
                0.0,
                MetricStatus::TargetMet,
                None,
            ),
        );
        dims.insert(
            "durability".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: Some(true),
                edit_converged: None,
                metrics: durability,
            },
        );

        // Edit cost: value 4 with unit objects_pre_sharding
        let mut edit = BTreeMap::new();
        edit.insert(
            "shards_changed_per_edit_p50".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::ObjectsPreSharding),
                &default_definition_id(
                    "edit_cost",
                    "shards_changed_per_edit_p50",
                    &MilestoneUnit::Known(MetricUnit::ObjectsPreSharding),
                ),
                rb,
                None,
                MeasurementState::Measured,
                Some(4.0),
                Some(4.0),
                4.0,
                None,
                4.0,
                MetricStatus::TargetMet,
                None,
            ),
        );
        dims.insert(
            "edit_cost".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: None,
                edit_converged: Some(true),
                metrics: edit,
            },
        );

        dims
    };

    // Milestone 2:
    // - ttfp_p50_ms: compatible improvement 260 -> 200 (SHOULD show -60.00 ms delta)
    // - head_discovery_time_s: newly active metric (SHOULD mark ACTIVATED, prior cell `not yet active`, no delta)
    // - data_loss_fraction: SAME numeric value 0.0 and SAME unit `rate`, AMENDED formula (SHOULD mark FORMULA_AMENDED, NO delta, superseded series gets NO floor/target)
    // - shards_changed_per_edit_p50: SAME numeric value 4, DIFFERENT unit `shards` vs `objects_pre_sharding` (SHOULD mark UNIT_CHANGED, NO delta, superseded series gets NO floor/target)
    let build_m2_dims = |rb: &str| {
        let mut dims = empty_dims();

        let mut opening = BTreeMap::new();
        opening.insert(
            "ttfp_p50_ms".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Milliseconds),
                "opening_speed.ttfp_p50_ms.v1",
                rb,
                None,
                MeasurementState::Measured,
                Some(200.0),
                Some(215.0),
                285.0,
                None,
                100.0,
                MetricStatus::Pass,
                Some(DeltaVsPrevious {
                    comparable: true,
                    kind: DeltaKind::MedianDiff,
                    delta_unit: Some("ms".to_owned()),
                    median_delta: Some(-60.0),
                    ci95_low: None,
                    ci95_high: None,
                    reason: None,
                }),
            ),
        );
        opening.insert(
            "head_discovery_time_s".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Seconds),
                "opening_speed.head_discovery_time_s.s.v1",
                rb,
                Some("ADR 0013"),
                MeasurementState::Measured,
                Some(1.25),
                Some(1.80),
                5.0,
                None,
                1.0,
                MetricStatus::Pass,
                Some(DeltaVsPrevious::not_comparable("metric_activated")),
            ),
        );
        dims.insert(
            "opening_speed".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: None,
                edit_converged: None,
                metrics: opening,
            },
        );

        let mut durability = BTreeMap::new();
        durability.insert(
            "data_loss_fraction".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Rate),
                "durability.data_loss_fraction.erasure_coded.v2",
                rb,
                Some("ADR 0008#78"),
                MeasurementState::Measured,
                Some(0.0),
                Some(0.0),
                0.0,
                Some(0.0),
                0.0,
                MetricStatus::TargetMet,
                Some(DeltaVsPrevious::not_comparable("formula_amended")),
            ),
        );
        dims.insert(
            "durability".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: Some(true),
                edit_converged: None,
                metrics: durability,
            },
        );

        let mut edit = BTreeMap::new();
        edit.insert(
            "shards_changed_per_edit_p50".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Shards),
                &default_definition_id(
                    "edit_cost",
                    "shards_changed_per_edit_p50",
                    &MilestoneUnit::Known(MetricUnit::Shards),
                ),
                rb,
                Some("ADR 0014"),
                MeasurementState::Measured,
                Some(4.0),
                Some(4.0),
                4.0,
                None,
                2.0,
                MetricStatus::Pass,
                Some(DeltaVsPrevious::not_comparable("unit_changed")),
            ),
        );
        dims.insert(
            "edit_cost".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: None,
                edit_converged: Some(true),
                metrics: edit,
            },
        );

        dims
    };

    // Milestone 3: compatible continuation of all Milestone 2 series + an
    // active UNMEASURABLE metric test on `tor` to verify state separation.
    let build_m3_dims = |rb: &str, make_unmeasurable: bool| {
        let mut dims = build_m2_dims(rb);
        {
            let opening = dims.get_mut("opening_speed").unwrap();
            let ttfp = opening.metrics.get_mut("ttfp_p50_ms").unwrap();
            if make_unmeasurable {
                ttfp.measurement_state = MeasurementState::Unmeasurable;
                ttfp.median = None;
                ttfp.worst = None;
                ttfp.status = MetricStatus::FloorFail;
                ttfp.delta_vs_previous = Some(DeltaVsPrevious::not_comparable("unmeasurable"));
            } else {
                ttfp.median = Some(180.0);
                ttfp.worst = Some(190.0);
                ttfp.delta_vs_previous = Some(DeltaVsPrevious {
                    comparable: true,
                    kind: DeltaKind::MedianDiff,
                    delta_unit: Some("ms".to_owned()),
                    median_delta: Some(-20.0),
                    ci95_low: None,
                    ci95_high: None,
                    reason: None,
                });
            }
            let head = opening.metrics.get_mut("head_discovery_time_s").unwrap();
            head.median = Some(0.85);
            head.worst = Some(1.10);
            head.status = MetricStatus::TargetMet;
            head.delta_vs_previous = Some(DeltaVsPrevious {
                comparable: true,
                kind: DeltaKind::MedianDiff,
                delta_unit: Some("s".to_owned()),
                median_delta: Some(-0.40),
                ci95_low: None,
                ci95_high: None,
                reason: None,
            });
        }
        {
            let edit = dims.get_mut("edit_cost").unwrap();
            let sh = edit.metrics.get_mut("shards_changed_per_edit_p50").unwrap();
            sh.median = Some(2.0);
            sh.worst = Some(2.0);
            sh.status = MetricStatus::TargetMet;
            sh.delta_vs_previous = Some(DeltaVsPrevious {
                comparable: true,
                kind: DeltaKind::MedianDiff,
                delta_unit: Some("shards".to_owned()),
                median_delta: Some(-2.0),
                ci95_low: None,
                ci95_high: None,
                reason: None,
            });
        }
        dims
    };

    let m1 = make_fixture_record(
        "0001-stage2-baseline",
        "Stage 2 pre-sharding baseline",
        2,
        None,
        SHA_A,
        SHA_B,
        SHA_C,
        build_m1_dims(&rb_direct),
        build_m1_dims(&rb_tor),
        None,
    );
    let m2 = make_fixture_record(
        "0002-sharding-ec-heads",
        "Sharding, EC amendment, and head discovery",
        2,
        Some("0001-stage2-baseline"),
        SHA_A,
        SHA_B,
        SHA_C,
        build_m2_dims(&rb_direct),
        build_m2_dims(&rb_tor),
        Some("ADR 0008#78, ADR 0014"),
    );
    let m3 = make_fixture_record(
        "0003-hill-climb",
        "Compatible optimization pass",
        2,
        Some("0002-sharding-ec-heads"),
        SHA_A,
        SHA_B,
        SHA_C,
        build_m3_dims(&rb_direct, false),
        build_m3_dims(&rb_tor, true),
        Some("ADR 0008#78, ADR 0014"),
    );

    let thresholds_json = r#"{
  "schema_version": 1,
  "active_stage": 2,
  "dimensions": {
    "opening_speed": { "stage": 1, "status": "active" },
    "durability": { "stage": 2, "status": "active" },
    "hosting_cost": { "stage": 2, "status": "active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "privacy": { "stage": 3, "status": "not_yet_active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" }
  },
  "suites": {
    "pr_smoke": ["stage2-edits-and-departures"]
  },
  "scenarios": {
    "stage2-edits-and-departures": {
      "direct": {
        "opening_speed": {
          "ttfp_p50_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 285.0, "target": 100.0 },
          "head_discovery_time_s": { "direction": "lower_is_better", "unit": "s", "amendment": "ADR 0013", "floor": 5.0, "target": 1.0 }
        },
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "unit": "rate", "definition_id": "durability.data_loss_fraction.erasure_coded.v2", "amendment": "ADR 0008#78", "floor": 0.0, "worst_seed_floor": 0.0, "target": 0.0 }
        },
        "edit_cost": {
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "unit": "shards", "amendment": "ADR 0014", "floor": 4.0, "target": 2.0 }
        }
      },
      "tor": {
        "opening_speed": {
          "ttfp_p50_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 285.0, "target": 100.0 },
          "head_discovery_time_s": { "direction": "lower_is_better", "unit": "s", "amendment": "ADR 0013", "floor": 5.0, "target": 1.0 }
        },
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "unit": "rate", "definition_id": "durability.data_loss_fraction.erasure_coded.v2", "amendment": "ADR 0008#78", "floor": 0.0, "worst_seed_floor": 0.0, "target": 0.0 }
        },
        "edit_cost": {
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "unit": "shards", "amendment": "ADR 0014", "floor": 4.0, "target": 2.0 }
        }
      }
    }
  }
}"#;

    let tmp = TempDir::new("boundaries");
    let records_dir = tmp.path.join("records");
    fs::create_dir_all(&records_dir).expect("create records dir");
    tmp.write(
        "records/0001-stage2-baseline.json",
        &m1.to_canonical_json().unwrap(),
    );
    tmp.write(
        "records/0002-sharding-ec-heads.json",
        &m2.to_canonical_json().unwrap(),
    );
    tmp.write(
        "records/0003-hill-climb.json",
        &m3.to_canonical_json().unwrap(),
    );
    let thresholds_path = tmp.write("thresholds.json", thresholds_json);
    let out_path = tmp.path.join("HISTORY.md");

    let opts = HistoryOptions {
        records_dir: records_dir.clone(),
        thresholds: thresholds_path.clone(),
        out: out_path.clone(),
        check: false,
    };
    let outcome = run_history_command(&opts).expect("generate history");
    assert_eq!(outcome.records_loaded, 3);
    assert_eq!(outcome.suites_rendered, 1);

    // Verify --check passes immediately when in sync.
    let check_opts = HistoryOptions {
        check: true,
        ..opts.clone()
    };
    run_history_command(&check_opts).expect("--check should pass when in sync");

    let md = fs::read_to_string(&out_path).expect("read generated HISTORY.md");

    // 1. All three boundary kinds are explicitly marked in Series Transitions.
    assert!(
        md.contains("| `UNIT_CHANGED` |"),
        "missing UNIT_CHANGED transition:\n{md}"
    );
    assert!(
        md.contains("| `FORMULA_AMENDED` |"),
        "missing FORMULA_AMENDED transition:\n{md}"
    );
    assert!(
        md.contains("| `ACTIVATED` |"),
        "missing ACTIVATED transition:\n{md}"
    );

    // Slice out only the per-profile tables (after `### Profile: `).
    let profile_section = md
        .split("### Profile: ")
        .skip(1)
        .collect::<Vec<_>>()
        .join("### Profile: ");

    // 2. Unit change (4 obj vs 4 shards): separate series rows, own units,
    //    NO delta at m2, NO retrospective floor/target on superseded row,
    //    AND compatible m2 -> m3 delta (-2 shards) IS shown!
    let edit_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Edit:** `shards_changed_per_edit_p50`"))
        .collect();
    assert_eq!(
        edit_rows.len(),
        4,
        "expected 2 series x 2 profiles = 4 rows"
    );
    // Superseded objects_pre_sharding row (direct)
    assert!(edit_rows[0].contains("`objects_pre_sharding`"));
    assert!(edit_rows[0].contains("SUPERSEDED at `0002-sharding-ec-heads`"));
    assert!(edit_rows[0].contains("| `4 obj` (worst `4 obj`) | — (superseded) | — (superseded) | — (superseded) | — (superseded) | `SUPERSEDED` |"));
    // New shards row (direct): prior series marked, m2 has NO delta, m3 HAS -2 shards delta!
    assert!(edit_rows[1].contains("`shards`"));
    assert!(edit_rows[1].contains("NEW SERIES: UNIT_CHANGED"));
    assert!(edit_rows[1].contains("| — (prior series) | `4 shards` (worst `4 shards`) | `2 shards` (`-2 shards`, worst `2 shards`) | `<= 4 shards` | `<= 2 shards` | `TARGET_MET` |"));
    assert!(!edit_rows[1].contains("`4 shards` (`+0 shards`"));

    // 3. Same-unit formula amendment (0.00% full_copy -> 0.00% erasure_coded):
    //    separate series rows, NO delta at m2, NO retrospective floor/target on superseded row!
    let dur_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Durability:** `data_loss_fraction`"))
        .collect();
    assert_eq!(dur_rows.len(), 4, "expected 2 series x 2 profiles = 4 rows");
    assert!(dur_rows[0].contains("`full_copy.v1`"));
    assert!(dur_rows[0].contains("| `0.00%` (worst `0.00%`) | — (superseded) | — (superseded) | — (superseded) | — (superseded) | `SUPERSEDED` |"));
    assert!(dur_rows[1].contains("`erasure_coded.v2`; `ADR 0008#78`"));
    assert!(dur_rows[1].contains("NEW SERIES: FORMULA_AMENDED"));
    assert!(dur_rows[1].contains(
        "| — (prior series) | `0.00%` (worst `0.00%`) | `0.00%` (`+0.00 pp`, worst `0.00%`) |"
    ));

    // 4. Newly active metric (`head_discovery_time_s`): prior cell is
    //    `not yet active` (never invented 0), m2 has NO delta, m3 HAS -0.40 s delta!
    let head_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Opening:** `head_discovery_time_s`"))
        .collect();
    assert_eq!(
        head_rows.len(),
        2,
        "expected 1 series x 2 profiles = 2 rows"
    );
    assert!(head_rows[0].contains("NEW SERIES: ACTIVATED"));
    assert!(head_rows[0].contains("| `not yet active` | `1.25 s` (worst `1.80 s`) | `0.85 s` (`-0.40 s`, worst `1.10 s`) | `<= 5.00 s` | `<= 1.00 s` | `TARGET_MET` |"));

    // 5. Compatible ttfp_p50_ms on direct shows deltas (-60.00 ms, -20.00 ms);
    //    on tor at m3 shows UNMEASURABLE (`FLOOR_FAIL`), distinct from `not yet active` and `0`!
    let ttfp_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Opening:** `ttfp_p50_ms`"))
        .collect();
    assert_eq!(ttfp_rows.len(), 2);
    assert!(ttfp_rows[0].contains("`200.00 ms` (`-60.00 ms`, worst `215.00 ms`)"));
    assert!(ttfp_rows[0].contains("`180.00 ms` (`-20.00 ms`, worst `190.00 ms`)"));
    assert!(ttfp_rows[1].contains("`UNMEASURABLE` (`FLOOR_FAIL`)"));
    assert!(ttfp_rows[1].ends_with("| `FLOOR_FAIL` |"));

    // 6. Verify all non-table lines respect MD013 (<= 80 chars).
    for (idx, line) in md.lines().enumerate() {
        if !line.starts_with('|') {
            assert!(
                line.chars().count() <= 80,
                "non-table line {} exceeds 80 chars ({} chars): {line:?}",
                idx + 1,
                line.chars().count()
            );
        }
    }

    // 7. Verify --check detects single-byte drift cleanly.
    fs::write(&out_path, format!("{md}\n")).expect("introduce trailing blank line drift");
    let err = run_history_command(&check_opts).expect_err("--check must catch drift");
    assert!(matches!(err, MilestoneError::HistoryDrift(_)));
}

#[test]
fn refuses_retrospective_comparison_when_current_threshold_disagrees_with_latest_series() {
    let seeds = [1000u64, 1001, 1002, 1003, 1004];
    let rb = derive_default_rebaseline_id("0.1.0", SHA_A, SHA_B, "pr-smoke-v1", &seeds);
    let mut dims = empty_dims();
    let mut edit = BTreeMap::new();
    edit.insert(
        "shards_changed_per_edit_p50".to_owned(),
        make_metric(
            MetricDirection::LowerIsBetter,
            MilestoneUnit::Known(MetricUnit::ObjectsPreSharding),
            &default_definition_id(
                "edit_cost",
                "shards_changed_per_edit_p50",
                &MilestoneUnit::Known(MetricUnit::ObjectsPreSharding),
            ),
            &rb,
            None,
            MeasurementState::Measured,
            Some(4.0),
            Some(4.0),
            4.0,
            None,
            4.0,
            MetricStatus::TargetMet,
            None,
        ),
    );
    dims.insert(
        "edit_cost".to_owned(),
        MilestoneDimensionRecord {
            status: DimensionStatus::Active,
            recovery_completed: None,
            edit_converged: Some(true),
            metrics: edit,
        },
    );
    let rec = make_fixture_record(
        "0001-pre-sharding",
        "Pre-sharding",
        2,
        None,
        SHA_A,
        SHA_B,
        SHA_C,
        dims.clone(),
        dims,
        None,
    );

    // Thresholds already moved to `shards` while record is still `objects_pre_sharding`.
    let thresholds = HistoryThresholds::parse_str(
        r#"{
  "schema_version": 1,
  "active_stage": 2,
  "dimensions": {
    "opening_speed": { "stage": 1, "status": "active" },
    "durability": { "stage": 2, "status": "active" },
    "hosting_cost": { "stage": 2, "status": "active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "privacy": { "stage": 3, "status": "not_yet_active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" }
  },
  "scenarios": {
    "stage2-edits-and-departures": {
      "direct": {
        "edit_cost": {
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "unit": "shards", "floor": 4.0, "target": 2.0 }
        }
      },
      "tor": {
        "edit_cost": {
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "unit": "shards", "floor": 4.0, "target": 2.0 }
        }
      }
    }
  }
}"#,
    )
    .expect("parse thresholds");

    let loaded = vec![LoadedMilestoneRecord {
        file_name: "0001-pre-sharding.json".to_owned(),
        record: rec,
    }];
    let md = render_history_markdown(
        &loaded,
        &thresholds,
        PathBuf::from("scorecard/records").as_path(),
        PathBuf::from("scorecard/thresholds.json").as_path(),
        PathBuf::from("scorecard/HISTORY.md").as_path(),
    );
    assert!(md.contains(
        "| — (incompatible threshold) | — (incompatible threshold) | `INCOMPATIBLE_THRESHOLD` |"
    ));
}

#[test]
fn breaks_series_on_provenance_or_rebaseline_change_and_distinguishes_failed_state() {
    let seeds = [1000u64, 1001, 1002, 1003, 1004];
    let rb_a = derive_default_rebaseline_id("0.1.0", SHA_A, SHA_B, "pr-smoke-v1", &seeds);
    let rb_d = derive_default_rebaseline_id("0.1.0", SHA_D, SHA_B, "pr-smoke-v1", &seeds);

    let make_opening = |rb: &str, state: MeasurementState, med: f64| {
        let mut dims = empty_dims();
        let mut opening = BTreeMap::new();
        opening.insert(
            "ttfp_p50_ms".to_owned(),
            make_metric(
                MetricDirection::LowerIsBetter,
                MilestoneUnit::Known(MetricUnit::Milliseconds),
                "opening_speed.ttfp_p50_ms.v1",
                rb,
                None,
                state,
                Some(med),
                Some(med + 5.0),
                285.0,
                None,
                100.0,
                if state == MeasurementState::Failed {
                    MetricStatus::FloorFail
                } else {
                    MetricStatus::Pass
                },
                None,
            ),
        );
        dims.insert(
            "opening_speed".to_owned(),
            MilestoneDimensionRecord {
                status: DimensionStatus::Active,
                recovery_completed: None,
                edit_converged: None,
                metrics: opening,
            },
        );
        dims
    };

    // M1: scenario SHA_A, measured 250ms
    let m1 = make_fixture_record(
        "0001-base",
        "Base",
        2,
        None,
        SHA_A,
        SHA_B,
        SHA_C,
        make_opening(&rb_a, MeasurementState::Measured, 250.0),
        make_opening(&rb_a, MeasurementState::Measured, 250.0),
        None,
    );
    // M2: same provenance SHA_A, explicit rebaseline_id change -> REBASELINE
    let m2 = make_fixture_record(
        "0002-rebaseline",
        "Explicit rebaseline",
        2,
        Some("0001-base"),
        SHA_A,
        SHA_B,
        SHA_C,
        make_opening("manual-rebaseline-v2", MeasurementState::Measured, 250.0),
        make_opening("manual-rebaseline-v2", MeasurementState::Measured, 250.0),
        None,
    );
    // M3: changed scenario manifest SHA_D -> PROVENANCE_CHANGED, plus active Failed state on direct
    let m3 = make_fixture_record(
        "0003-prov-drift",
        "Scenario manifest changed",
        2,
        Some("0002-rebaseline"),
        SHA_D,
        SHA_B,
        SHA_C,
        make_opening(&rb_d, MeasurementState::Failed, 250.0),
        make_opening(&rb_d, MeasurementState::Measured, 250.0),
        None,
    );

    let thresholds = HistoryThresholds::parse_str(
        r#"{
  "schema_version": 1,
  "active_stage": 2,
  "dimensions": {
    "opening_speed": { "stage": 1, "status": "active" },
    "durability": { "stage": 2, "status": "active" },
    "hosting_cost": { "stage": 2, "status": "active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "privacy": { "stage": 3, "status": "not_yet_active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" }
  },
  "scenarios": {
    "stage2-edits-and-departures": {
      "direct": {
        "opening_speed": {
          "ttfp_p50_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 285.0, "target": 100.0 }
        }
      },
      "tor": {
        "opening_speed": {
          "ttfp_p50_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 285.0, "target": 100.0 }
        }
      }
    }
  }
}"#,
    )
    .expect("parse thresholds");

    let loaded = vec![
        LoadedMilestoneRecord {
            file_name: "0001-base.json".to_owned(),
            record: m1.clone(),
        },
        LoadedMilestoneRecord {
            file_name: "0002-rebaseline.json".to_owned(),
            record: m2,
        },
        LoadedMilestoneRecord {
            file_name: "0003-prov-drift.json".to_owned(),
            record: m3,
        },
    ];

    let md = render_history_markdown(
        &loaded,
        &thresholds,
        PathBuf::from("scorecard/records").as_path(),
        PathBuf::from("scorecard/thresholds.json").as_path(),
        PathBuf::from("scorecard/HISTORY.md").as_path(),
    );

    assert!(md.contains("| `REBASELINE` |"));
    assert!(md.contains("| `PROVENANCE_CHANGED` |"));
    assert!(md.contains("`250.00 ms` (`FAILED`, worst `255.00 ms`)"));
    assert!(
        !md.contains("`+0.00 ms`"),
        "no delta may be emitted across rebaseline or provenance boundaries:\n{md}"
    );

    // Duplicate milestone_id in records directory must be rejected.
    let tmp = TempDir::new("dup-id");
    let rec_json = m1.to_canonical_json().unwrap();
    tmp.write("records/a.json", &rec_json);
    tmp.write("records/b.json", &rec_json);
    let th_path = tmp.write("thresholds.json", r#"{"schema_version":1,"active_stage":2,"dimensions":{"opening_speed":{"stage":1,"status":"active"},"durability":{"stage":2,"status":"active"},"hosting_cost":{"stage":2,"status":"active"},"edit_cost":{"stage":2,"status":"active"},"fairness":{"stage":3,"status":"not_yet_active"},"attack_survival":{"stage":3,"status":"not_yet_active"},"privacy":{"stage":3,"status":"not_yet_active"},"ease_of_use":{"stage":4,"status":"not_yet_active"}},"scenarios":{}}"#);
    let err = run_history_command(&HistoryOptions {
        records_dir: tmp.path.join("records"),
        thresholds: th_path,
        out: tmp.path.join("HISTORY.md"),
        check: false,
    })
    .expect_err("duplicate milestone_id must fail");
    assert!(err.to_string().contains("duplicate milestone_id"));
}
