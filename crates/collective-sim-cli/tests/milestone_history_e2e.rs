//! End-to-end integration tests for `collective-sim-cli record` and
//! `collective-sim-cli history` (ADR 0008 milestone snapshots, series
//! transition boundaries, `markdownlint-cli2` cleanliness, and `--check`
//! drift detection).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

#[allow(dead_code)]
#[path = "../src/json.rs"]
mod json;

use json::JsonValue;

const BIN_PATH: &str = env!("CARGO_BIN_EXE_collective-sim-cli");

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempTestDir {
    path: PathBuf,
}

impl TempTestDir {
    fn new(label: &str) -> Self {
        let id = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path =
            std::env::temp_dir().join(format!("collective-milestone-e2e-{label}-{pid}-{id}"));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn write_file(&self, rel: &str, content: &str) -> PathBuf {
        let full = self.path.join(rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent dir");
        }
        fs::write(&full, content.as_bytes()).expect("write fixture");
        full
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.path.join(rel)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(args)
        .output()
        .expect("spawn collective-sim-cli")
}

fn assert_ok(ctx: &str, out: &Output) {
    assert!(
        out.status.success(),
        "{ctx} failed ({}):\nstdout:\n{}\nstderr:\n{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

fn assert_canonical_sorted_keys(json_text: &str) {
    // Parse with our canonical parser and re-serialize: exact byte equality
    // proves every object in the document has strictly sorted keys and
    // canonical 2-space pretty formatting.
    let parsed = JsonValue::parse(json_text).expect("valid RFC 8259 JSON");
    let canonical = parsed
        .to_canonical_pretty()
        .expect("canonical serialization");
    assert_eq!(
        json_text, canonical,
        "output JSON must be canonical sorted-key UTF-8 JSON"
    );
}

fn assert_markdownlint_clean(md_path: &Path) {
    let config_path = repo_root().join(".markdownlint-cli2.jsonc");
    let output = Command::new("markdownlint-cli2")
        .arg("--config")
        .arg(&config_path)
        .arg(md_path)
        .output();
    match output {
        Ok(out) => {
            assert!(
                out.status.success(),
                "markdownlint-cli2 reported issues on {}:\nstdout:\n{}\nstderr:\n{}",
                md_path.display(),
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            );
        }
        Err(err) => {
            panic!("failed to execute markdownlint-cli2: {err}");
        }
    }
}

#[test]
fn record_produces_bit_identical_canonical_json_and_supports_previous_modes() {
    let tmp = TempTestDir::new("record-determinism");
    let out1 = tmp.path("r1.json");
    let out2 = tmp.path("r2.json");

    let run_once = |out_path: &Path| {
        let out_str = out_path.to_str().unwrap();
        let output = run_cli(&[
            "record",
            "--id",
            "0002-stage2-smoke-test",
            "--title",
            "Stage 2 smoke test",
            "--suite",
            "smoke",
            "--baseline",
            "scorecard/baselines/smoke.json",
            "--previous",
            "scorecard/records/0001-stage1-baseline.json",
            "--thresholds",
            "scorecard/thresholds.json",
            "--adr",
            "ADR 0008",
            "--pr",
            "#121",
            "--out",
            out_str,
        ]);
        assert_ok("record smoke", &output);
    };

    run_once(&out1);
    run_once(&out2);

    let text1 = fs::read_to_string(&out1).expect("read r1");
    let text2 = fs::read_to_string(&out2).expect("read r2");
    assert_eq!(
        text1, text2,
        "record output must be bit-identical across runs"
    );
    assert_canonical_sorted_keys(&text1);

    let parsed = JsonValue::parse(&text1).expect("parse recorded milestone");
    assert_eq!(
        parsed.at(&["record_kind"]).as_str(),
        Some("scorecard_milestone")
    );
    assert_eq!(parsed.at(&["active_stage"]).as_u64(), Some(2));
    assert_eq!(
        parsed.at(&["previous_milestone_id"]).as_str(),
        Some("0001-stage1-baseline")
    );

    // Stage 1 -> Stage 2 continuity on stage1-opening-speed produces comparable 0.0 delta.
    let s1_ttfp = parsed.at(&[
        "scenarios",
        "stage1-opening-speed",
        "direct",
        "dimensions",
        "opening_speed",
        "metrics",
        "ttfp_p50_ms",
    ]);
    assert_eq!(s1_ttfp.at(&["unit"]).as_str(), Some("ms"));
    assert_eq!(
        s1_ttfp.at(&["definition_id"]).as_str(),
        Some("opening_speed.ttfp_p50_ms.v1")
    );
    assert_eq!(
        s1_ttfp.at(&["delta_vs_previous", "comparable"]).as_bool(),
        Some(true)
    );
    assert_eq!(
        s1_ttfp.at(&["delta_vs_previous", "kind"]).as_str(),
        Some("median_diff")
    );
    assert_eq!(
        s1_ttfp.at(&["delta_vs_previous", "median_delta"]).as_f64(),
        Some(0.0)
    );

    // Stage 2 newly active Edit Cost metric preserves `objects_pre_sharding` and marks activation.
    let s2_edit = parsed.at(&[
        "scenarios",
        "stage2-edits-and-departures",
        "tor",
        "dimensions",
        "edit_cost",
        "metrics",
        "shards_changed_per_edit_p50",
    ]);
    assert_eq!(s2_edit.at(&["unit"]).as_str(), Some("objects_pre_sharding"));
    assert_eq!(
        s2_edit.at(&["definition_id"]).as_str(),
        Some("edit_cost.shards_changed_per_edit_p50.objects_pre_sharding.v1")
    );
    assert_eq!(
        s2_edit.at(&["delta_vs_previous", "comparable"]).as_bool(),
        Some(false)
    );
    assert_eq!(
        s2_edit.at(&["delta_vs_previous", "reason"]).as_str(),
        Some("metric_activated")
    );

    // Passing a raw baseline JSON as --previous produces paired_median with 95% CI.
    let out_raw_prev = tmp.path("r_raw_prev.json");
    let raw_prev_out = run_cli(&[
        "record",
        "--id",
        "0002-raw-prev",
        "--title",
        "Paired against raw baseline",
        "--suite",
        "smoke",
        "--baseline",
        "scorecard/baselines/smoke.json",
        "--previous",
        "scorecard/baselines/smoke.json",
        "--thresholds",
        "scorecard/thresholds.json",
        "--out",
        out_raw_prev.to_str().unwrap(),
    ]);
    assert_ok("record with raw baseline previous", &raw_prev_out);
    let raw_parsed = JsonValue::parse(&fs::read_to_string(&out_raw_prev).unwrap()).unwrap();
    let paired_delta = raw_parsed.at(&[
        "scenarios",
        "stage2-edits-and-departures",
        "direct",
        "dimensions",
        "opening_speed",
        "metrics",
        "ttfp_p50_ms",
        "delta_vs_previous",
    ]);
    assert_eq!(paired_delta.at(&["comparable"]).as_bool(), Some(true));
    assert_eq!(paired_delta.at(&["kind"]).as_str(), Some("paired_median"));
    assert_eq!(paired_delta.at(&["median_delta"]).as_f64(), Some(0.0));
    assert_eq!(paired_delta.at(&["ci95_low"]).as_f64(), Some(0.0));
    assert_eq!(paired_delta.at(&["ci95_high"]).as_f64(), Some(0.0));

    // Reject suite mismatch cleanly.
    let bad_suite = run_cli(&[
        "record",
        "--id",
        "0099-bad-suite",
        "--title",
        "Bad suite",
        "--suite",
        "full",
        "--baseline",
        "scorecard/baselines/smoke.json",
        "--thresholds",
        "scorecard/thresholds.json",
        "--out",
        tmp.path("never.json").to_str().unwrap(),
    ]);
    assert!(!bad_suite.status.success());
    assert!(!tmp.path("never.json").exists());
}

#[test]
fn acceptance_fixtures_mark_unit_amendment_and_new_metric_boundaries_and_pass_lint() {
    let tmp = TempTestDir::new("acceptance-boundaries");
    let records_dir = tmp.path("records");
    fs::create_dir_all(&records_dir).expect("create records dir");

    // 1. Start from real Stage 2 smoke baseline & thresholds to build realistic
    //    records via `record` for Milestone 1 (objects_pre_sharding, full_copy.v1)
    //    and Milestone 2 (unit switched to `shards` with EQUAL numeric value `4`,
    //    SAME-unit formula amendment on `durability.data_loss_fraction` with EQUAL
    //    numeric value `0.0`, plus compatible improvement on `opening_speed`),
    //    and Milestone 3 (compatible continuation + newly active `head_discovery_time_s`
    //    + failed/unmeasurable vs measured zero + separate `dual` profile check).
    let base_smoke_text = fs::read_to_string(repo_root().join("scorecard/baselines/smoke.json"))
        .expect("read smoke baseline");
    let base_thresholds_text =
        fs::read_to_string(repo_root().join("scorecard/thresholds.json")).expect("read thresholds");

    // Record Milestone 1 from untouched Stage 2 smoke baseline.
    let m1_path = records_dir.join("0001-stage2-presharding.json");
    assert_ok(
        "record m1",
        &run_cli(&[
            "record",
            "--id",
            "0001-stage2-presharding",
            "--title",
            "Stage 2 pre-sharding",
            "--suite",
            "smoke",
            "--baseline",
            "scorecard/baselines/smoke.json",
            "--thresholds",
            "scorecard/thresholds.json",
            "--out",
            m1_path.to_str().unwrap(),
        ]),
    );

    // Build Milestone 2 baseline:
    // - Switch `shards_changed_per_edit_{p50,p95}` unit from `objects_pre_sharding`
    //   to `shards` while keeping the EXACT SAME numeric value `4`!
    // - Keep `durability.data_loss_fraction` at `0.0` (`rate`), amended via CLI flags!
    // - Improve `stage1-opening-speed` direct `ttfp_p50_ms` by -50ms (compatible!).
    let mut m2_baseline_json = JsonValue::parse(&base_smoke_text).unwrap();
    let mut m2_thresholds_json = JsonValue::parse(&base_thresholds_text).unwrap();

    // Switch unit to `shards` on stage2-edits-and-departures (keep values = 4).
    for prof in ["direct", "tor"] {
        for metric in ["shards_changed_per_edit_p50", "shards_changed_per_edit_p95"] {
            if let JsonValue::Object(root) = &mut m2_baseline_json {
                let m_obj = root
                    .get_mut("scenarios")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("stage2-edits-and-departures")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut(prof)
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("dimensions")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("edit_cost")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("metrics")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut(metric)
                    .unwrap()
                    .as_object_mut_unchecked();
                m_obj.insert("unit".to_owned(), JsonValue::string("shards"));
            }
            if let JsonValue::Object(troot) = &mut m2_thresholds_json {
                let t_obj = troot
                    .get_mut("scenarios")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("stage2-edits-and-departures")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut(prof)
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut("edit_cost")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut(metric)
                    .unwrap()
                    .as_object_mut_unchecked();
                t_obj.insert("unit".to_owned(), JsonValue::string("shards"));
                t_obj.insert("target".to_owned(), JsonValue::uint(2));
            }
        }
    }

    // Compatible improvement: reduce stage1-opening-speed direct ttfp_p50_ms by 50 ms on every seed.
    if let JsonValue::Object(root) = &mut m2_baseline_json {
        let ttfp = root
            .get_mut("scenarios")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("stage1-opening-speed")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("direct")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("dimensions")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("opening_speed")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("metrics")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("ttfp_p50_ms")
            .unwrap()
            .as_object_mut_unchecked();

        let new_ns: Vec<u64> = ttfp["per_seed_ns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap() - 50_000_000)
            .collect();
        let mut sorted = new_ns.clone();
        sorted.sort_unstable();
        ttfp.insert(
            "per_seed_ns".to_owned(),
            JsonValue::Array(new_ns.iter().copied().map(JsonValue::uint).collect()),
        );
        ttfp.insert("p25_ns".to_owned(), JsonValue::uint(sorted[1]));
        ttfp.insert("median_ns".to_owned(), JsonValue::uint(sorted[2]));
        ttfp.insert("p75_ns".to_owned(), JsonValue::uint(sorted[3]));
        ttfp.insert("worst_ns".to_owned(), JsonValue::uint(sorted[4]));
        ttfp.insert("p25".to_owned(), JsonValue::float(sorted[1] as f64 / 1e6));
        ttfp.insert(
            "median".to_owned(),
            JsonValue::float(sorted[2] as f64 / 1e6),
        );
        ttfp.insert("p75".to_owned(), JsonValue::float(sorted[3] as f64 / 1e6));
        ttfp.insert("worst".to_owned(), JsonValue::float(sorted[4] as f64 / 1e6));
    }

    let m2_baseline_path = tmp.write_file(
        "m2-baseline.json",
        &m2_baseline_json.to_canonical_pretty().unwrap(),
    );
    let m2_thresholds_path = tmp.write_file(
        "m2-thresholds.json",
        &m2_thresholds_json.to_canonical_pretty().unwrap(),
    );
    let m2_path = records_dir.join("0002-sharding-and-ec.json");

    assert_ok(
        "record m2 with unit switch and formula amendment",
        &run_cli(&[
            "record",
            "--id",
            "0002-sharding-and-ec",
            "--title",
            "ADR 0014 sharding + #78 EC amendment",
            "--suite",
            "smoke",
            "--baseline",
            m2_baseline_path.to_str().unwrap(),
            "--previous",
            m1_path.to_str().unwrap(),
            "--thresholds",
            m2_thresholds_path.to_str().unwrap(),
            "--definition-override",
            "durability.data_loss_fraction=durability.data_loss_fraction.erasure_coded.v2",
            "--amendment",
            "durability.data_loss_fraction=ADR 0008#78",
            "--amendment",
            "edit_cost.shards_changed_per_edit_p50=ADR 0014",
            "--amendment",
            "edit_cost.shards_changed_per_edit_p95=ADR 0014",
            "--adr",
            "ADR 0014",
            "--out",
            m2_path.to_str().unwrap(),
        ]),
    );

    // Verify `record` itself persisted non-comparable deltas for unit_changed & formula_amended,
    // and a comparable -50 ms delta for stage1-opening-speed direct ttfp_p50_ms!
    let m2_doc = JsonValue::parse(&fs::read_to_string(&m2_path).unwrap()).unwrap();
    let m2_shards_delta = m2_doc.at(&[
        "scenarios",
        "stage2-edits-and-departures",
        "direct",
        "dimensions",
        "edit_cost",
        "metrics",
        "shards_changed_per_edit_p50",
        "delta_vs_previous",
    ]);
    assert_eq!(m2_shards_delta.at(&["comparable"]).as_bool(), Some(false));
    assert_eq!(
        m2_shards_delta.at(&["reason"]).as_str(),
        Some("unit_changed")
    );
    assert!(m2_shards_delta.at(&["median_delta"]).is_null());

    let m2_dlf_delta = m2_doc.at(&[
        "scenarios",
        "stage2-edits-and-departures",
        "direct",
        "dimensions",
        "durability",
        "metrics",
        "data_loss_fraction",
        "delta_vs_previous",
    ]);
    assert_eq!(m2_dlf_delta.at(&["comparable"]).as_bool(), Some(false));
    assert_eq!(
        m2_dlf_delta.at(&["reason"]).as_str(),
        Some("formula_amended")
    );
    assert!(m2_dlf_delta.at(&["median_delta"]).is_null());

    let m2_ttfp_delta = m2_doc.at(&[
        "scenarios",
        "stage1-opening-speed",
        "direct",
        "dimensions",
        "opening_speed",
        "metrics",
        "ttfp_p50_ms",
        "delta_vs_previous",
    ]);
    assert_eq!(m2_ttfp_delta.at(&["comparable"]).as_bool(), Some(true));
    assert!((m2_ttfp_delta.at(&["median_delta"]).as_f64().unwrap() + 50.0).abs() < 1e-6);

    // Build Milestone 3 record by cloning M2 and:
    // - activating a brand-new metric `opening_speed.head_discovery_time_s` (1.50 s)
    // - reducing `shards_changed_per_edit_p50` from 4 shards -> 2 shards (compatible delta!)
    // - marking `tor` `ttfp_p95_ms` as active UNMEASURABLE (distinct from `not yet active` and `0`)
    let rb_direct = m2_doc
        .at(&[
            "scenarios",
            "stage2-edits-and-departures",
            "direct",
            "dimensions",
            "opening_speed",
            "metrics",
            "ttfp_p50_ms",
            "rebaseline_id",
        ])
        .as_str()
        .unwrap()
        .to_owned();
    let rb_tor = m2_doc
        .at(&[
            "scenarios",
            "stage2-edits-and-departures",
            "tor",
            "dimensions",
            "opening_speed",
            "metrics",
            "ttfp_p50_ms",
            "rebaseline_id",
        ])
        .as_str()
        .unwrap()
        .to_owned();

    let mut m3_doc = m2_doc.clone();
    if let JsonValue::Object(root) = &mut m3_doc {
        root.insert(
            "milestone_id".to_owned(),
            JsonValue::string("0003-head-discovery-and-shards"),
        );
        root.insert(
            "title".to_owned(),
            JsonValue::string("Head discovery activation and shard optimization"),
        );
        root.insert(
            "previous_milestone_id".to_owned(),
            JsonValue::string("0002-sharding-and-ec"),
        );

        let make_head_metric = |rb: &str| {
            let mut m = BTreeMap::new();
            m.insert("amendment".to_owned(), JsonValue::string("ADR 0013"));
            m.insert("censored".to_owned(), JsonValue::Bool(false));
            m.insert(
                "definition_id".to_owned(),
                JsonValue::string("opening_speed.head_discovery_time_s.s.v1"),
            );
            let mut d = BTreeMap::new();
            d.insert("ci95_high".to_owned(), JsonValue::Null);
            d.insert("ci95_low".to_owned(), JsonValue::Null);
            d.insert("comparable".to_owned(), JsonValue::Bool(false));
            d.insert("delta_unit".to_owned(), JsonValue::Null);
            d.insert("kind".to_owned(), JsonValue::string("not_comparable"));
            d.insert("median_delta".to_owned(), JsonValue::Null);
            d.insert("reason".to_owned(), JsonValue::string("metric_activated"));
            m.insert("delta_vs_previous".to_owned(), JsonValue::Object(d));
            m.insert("direction".to_owned(), JsonValue::string("lower_is_better"));
            m.insert("floor".to_owned(), JsonValue::float(5.0));
            m.insert(
                "measurement_state".to_owned(),
                JsonValue::string("measured"),
            );
            m.insert("median".to_owned(), JsonValue::float(1.5));
            m.insert("p25".to_owned(), JsonValue::float(1.4));
            m.insert("p75".to_owned(), JsonValue::float(1.6));
            m.insert("rebaseline_id".to_owned(), JsonValue::string(rb));
            m.insert("status".to_owned(), JsonValue::string("PASS"));
            m.insert("target".to_owned(), JsonValue::float(1.0));
            m.insert("unit".to_owned(), JsonValue::string("s"));
            m.insert("worst".to_owned(), JsonValue::float(1.9));
            m.insert("worst_seed_floor".to_owned(), JsonValue::Null);
            JsonValue::Object(m)
        };

        for (prof, rb) in [("direct", &rb_direct), ("tor", &rb_tor)] {
            let prof_obj = root
                .get_mut("scenarios")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("stage2-edits-and-departures")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut(prof)
                .unwrap()
                .as_object_mut_unchecked();

            prof_obj
                .get_mut("dimensions")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("opening_speed")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("metrics")
                .unwrap()
                .as_object_mut_unchecked()
                .insert("head_discovery_time_s".to_owned(), make_head_metric(rb));

            let sh = prof_obj
                .get_mut("dimensions")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("edit_cost")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("metrics")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("shards_changed_per_edit_p50")
                .unwrap()
                .as_object_mut_unchecked();
            sh.insert("median".to_owned(), JsonValue::float(2.0));
            sh.insert("p25".to_owned(), JsonValue::float(2.0));
            sh.insert("p75".to_owned(), JsonValue::float(2.0));
            sh.insert("worst".to_owned(), JsonValue::float(2.0));
            sh.insert("status".to_owned(), JsonValue::string("TARGET_MET"));
            let mut d = BTreeMap::new();
            d.insert("ci95_high".to_owned(), JsonValue::Null);
            d.insert("ci95_low".to_owned(), JsonValue::Null);
            d.insert("comparable".to_owned(), JsonValue::Bool(true));
            d.insert("delta_unit".to_owned(), JsonValue::string("shards"));
            d.insert("kind".to_owned(), JsonValue::string("median_diff"));
            d.insert("median_delta".to_owned(), JsonValue::float(-2.0));
            d.insert("reason".to_owned(), JsonValue::Null);
            sh.insert("delta_vs_previous".to_owned(), JsonValue::Object(d));
        }

        // Make stage1-opening-speed tor ttfp_p95_ms active UNMEASURABLE.
        let tor_p95 = root
            .get_mut("scenarios")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("stage1-opening-speed")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("tor")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("dimensions")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("opening_speed")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("metrics")
            .unwrap()
            .as_object_mut_unchecked()
            .get_mut("ttfp_p95_ms")
            .unwrap()
            .as_object_mut_unchecked();
        tor_p95.insert(
            "measurement_state".to_owned(),
            JsonValue::string("unmeasurable"),
        );
        tor_p95.insert("median".to_owned(), JsonValue::Null);
        tor_p95.insert("p25".to_owned(), JsonValue::Null);
        tor_p95.insert("p75".to_owned(), JsonValue::Null);
        tor_p95.insert("worst".to_owned(), JsonValue::Null);
        tor_p95.insert("status".to_owned(), JsonValue::string("FLOOR_FAIL"));
        let mut d = BTreeMap::new();
        d.insert("ci95_high".to_owned(), JsonValue::Null);
        d.insert("ci95_low".to_owned(), JsonValue::Null);
        d.insert("comparable".to_owned(), JsonValue::Bool(false));
        d.insert("delta_unit".to_owned(), JsonValue::Null);
        d.insert("kind".to_owned(), JsonValue::string("not_comparable"));
        d.insert("median_delta".to_owned(), JsonValue::Null);
        d.insert("reason".to_owned(), JsonValue::string("unmeasurable"));
        tor_p95.insert("delta_vs_previous".to_owned(), JsonValue::Object(d));
    }

    let m3_path = records_dir.join("0003-head-discovery-and-shards.json");
    fs::write(&m3_path, m3_doc.to_canonical_pretty().unwrap().as_bytes()).unwrap();

    // Update fixture thresholds to reflect the amended durability formula,
    // `shards` unit with `ADR 0014`, and newly active `head_discovery_time_s`.
    if let JsonValue::Object(troot) = &mut m2_thresholds_json {
        for prof in ["direct", "tor"] {
            let prof_t = troot
                .get_mut("scenarios")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("stage2-edits-and-departures")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut(prof)
                .unwrap()
                .as_object_mut_unchecked();

            let dlf_t = prof_t
                .get_mut("durability")
                .unwrap()
                .as_object_mut_unchecked()
                .get_mut("data_loss_fraction")
                .unwrap()
                .as_object_mut_unchecked();
            dlf_t.insert(
                "definition_id".to_owned(),
                JsonValue::string("durability.data_loss_fraction.erasure_coded.v2"),
            );
            dlf_t.insert("amendment".to_owned(), JsonValue::string("ADR 0008#78"));

            for metric in ["shards_changed_per_edit_p50", "shards_changed_per_edit_p95"] {
                let sh_t = prof_t
                    .get_mut("edit_cost")
                    .unwrap()
                    .as_object_mut_unchecked()
                    .get_mut(metric)
                    .unwrap()
                    .as_object_mut_unchecked();
                sh_t.insert("amendment".to_owned(), JsonValue::string("ADR 0014"));
            }

            let mut head_t = BTreeMap::new();
            head_t.insert("amendment".to_owned(), JsonValue::string("ADR 0013"));
            head_t.insert("direction".to_owned(), JsonValue::string("lower_is_better"));
            head_t.insert("floor".to_owned(), JsonValue::float(5.0));
            head_t.insert("target".to_owned(), JsonValue::float(1.0));
            head_t.insert("unit".to_owned(), JsonValue::string("s"));
            prof_t
                .get_mut("opening_speed")
                .unwrap()
                .as_object_mut_unchecked()
                .insert(
                    "head_discovery_time_s".to_owned(),
                    JsonValue::Object(head_t),
                );
        }
    }
    let final_thresholds_path = tmp.write_file(
        "final-thresholds.json",
        &m2_thresholds_json.to_canonical_pretty().unwrap(),
    );
    let history_path = tmp.path("HISTORY.md");

    // Generate HISTORY.md and verify --check passes.
    assert_ok(
        "history generate",
        &run_cli(&[
            "history",
            "--records-dir",
            records_dir.to_str().unwrap(),
            "--thresholds",
            final_thresholds_path.to_str().unwrap(),
            "--out",
            history_path.to_str().unwrap(),
        ]),
    );
    assert_ok(
        "history --check",
        &run_cli(&[
            "history",
            "--records-dir",
            records_dir.to_str().unwrap(),
            "--thresholds",
            final_thresholds_path.to_str().unwrap(),
            "--out",
            history_path.to_str().unwrap(),
            "--check",
        ]),
    );

    // Must pass markdownlint-cli2 with zero issues!
    assert_markdownlint_clean(&history_path);

    let md = fs::read_to_string(&history_path).unwrap();
    let profile_section = md
        .split("### Profile: ")
        .skip(1)
        .collect::<Vec<_>>()
        .join("### Profile: ");

    // Verify marked boundaries in transitions table.
    assert!(md.contains("| `UNIT_CHANGED` |"));
    assert!(md.contains("| `FORMULA_AMENDED` |"));
    assert!(md.contains("| `ACTIVATED` |"));

    // Verify equal numeric value (4 vs 4) with unit switch shows separate series,
    // no delta at m2, no retrospective floor/target on superseded row, and -2 shards delta at m3!
    let edit_p50_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Edit:** `shards_changed_per_edit_p50`"))
        .collect();
    assert_eq!(edit_p50_rows.len(), 4);
    assert!(edit_p50_rows[0].contains("| `4 obj` (worst `4 obj`) | — (superseded) | — (superseded) | — (superseded) | — (superseded) | `SUPERSEDED` |"));
    assert!(edit_p50_rows[1].contains("| — (prior series) | `4 shards` (worst `4 shards`) | `2 shards` (`-2 shards`, worst `2 shards`) | `<= 4 shards` | `<= 2 shards` | `TARGET_MET` |"));

    // Verify same-unit formula amendment (0.00% full_copy -> 0.00% erasure_coded) shows
    // separate series, no delta at m2, no retrospective floor/target on superseded row!
    let dlf_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Durability:** `data_loss_fraction`"))
        .collect();
    assert_eq!(dlf_rows.len(), 4);
    assert!(dlf_rows[0].contains("| `0.00%` (worst `0.00%`) | — (superseded) | — (superseded) | — (superseded) | — (superseded) | `SUPERSEDED` |"));
    assert!(dlf_rows[1].contains("`erasure_coded.v2`; `ADR 0008#78`"));
    assert!(dlf_rows[1].contains("| — (prior series) | `0.00%` (worst `0.00%`) | `0.00%` (`+0.00 pp`, worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |"));

    // Verify newly active metric (`head_discovery_time_s`) has `not yet active` in M1 & M2 (never 0) and no delta at M3!
    let head_rows: Vec<&str> = profile_section
        .lines()
        .filter(|l| l.contains("**Opening:** `head_discovery_time_s`"))
        .collect();
    assert_eq!(head_rows.len(), 2);
    assert!(head_rows[0].contains("| `not yet active` | `not yet active` | `1.50 s` (worst `1.90 s`) | `<= 5.00 s` | `<= 1.00 s` | `PASS` |"));

    // Verify compatible M1 -> M2 delta (-50.00 ms) on stage1-opening-speed direct ttfp_p50_ms!
    let s1_ttfp_direct = profile_section.lines().find(|l| {
        l.contains("| `stage1-opening-speed` | **Opening:** `ttfp_p50_ms` |")
            && l.contains("`-50.00 ms`")
    });
    assert!(
        s1_ttfp_direct.is_some(),
        "expected compatible -50.00 ms delta on stage1-opening-speed direct ttfp_p50_ms"
    );

    // Verify active UNMEASURABLE on stage1-opening-speed tor ttfp_p95_ms renders distinctly as FLOOR_FAIL.
    let s1_tor_p95 = profile_section.lines().find(|l| {
        l.contains("| `stage1-opening-speed` | **Opening:** `ttfp_p95_ms` |")
            && l.contains("`UNMEASURABLE` (`FLOOR_FAIL`)")
    });
    assert!(
        s1_tor_p95.is_some(),
        "expected active UNMEASURABLE (`FLOOR_FAIL`) on tor ttfp_p95_ms"
    );
}

#[test]
fn committed_history_is_bit_identical_lint_clean_and_check_detects_drift() {
    // 1. Committed scorecard/HISTORY.md passes --check.
    assert_ok(
        "committed history --check",
        &run_cli(&[
            "history",
            "--records-dir",
            "scorecard/records",
            "--thresholds",
            "scorecard/thresholds.json",
            "--out",
            "scorecard/HISTORY.md",
            "--check",
        ]),
    );

    // 2. Regenerating twice into separate paths yields bit-identical output matching committed HISTORY.md.
    let tmp = TempTestDir::new("committed-history");
    let copy_a = tmp.path("a/HISTORY.md");
    let copy_b = tmp.path("b/HISTORY.md");
    fs::create_dir_all(copy_a.parent().unwrap()).unwrap();
    fs::create_dir_all(copy_b.parent().unwrap()).unwrap();

    // Generate into a directory mirroring `scorecard/` layout so relative paths match.
    let mirror_dir = tmp.path("mirror");
    fs::create_dir_all(mirror_dir.join("records")).unwrap();
    for entry in fs::read_dir(repo_root().join("scorecard/records")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".json") {
            fs::copy(entry.path(), mirror_dir.join("records").join(&name)).unwrap();
        }
    }
    fs::copy(
        repo_root().join("scorecard/thresholds.json"),
        mirror_dir.join("thresholds.json"),
    )
    .unwrap();
    // Also place a non_simulated_report JSON to confirm it is skipped cleanly.
    fs::write(
        mirror_dir.join("records/9999-cpu-bench.json"),
        "{\n  \"record_kind\": \"non_simulated_report\",\n  \"schema_version\": 1\n}\n",
    )
    .unwrap();

    let gen_a = mirror_dir.join("HISTORY.md");
    let gen_b = mirror_dir.join("HISTORY-copy.md");
    for target in [&gen_a, &gen_b] {
        assert_ok(
            "generate mirrored history",
            &run_cli(&[
                "history",
                "--records-dir",
                mirror_dir.join("records").to_str().unwrap(),
                "--thresholds",
                mirror_dir.join("thresholds.json").to_str().unwrap(),
                "--out",
                target.to_str().unwrap(),
            ]),
        );
    }

    let text_a = fs::read_to_string(&gen_a).unwrap();
    let text_b = fs::read_to_string(&gen_b).unwrap();
    let committed = fs::read_to_string(repo_root().join("scorecard/HISTORY.md")).unwrap();
    assert_eq!(text_a, text_b, "history generation must be bit-identical");
    assert_eq!(
        text_a, committed,
        "mirrored generation must match committed scorecard/HISTORY.md byte-for-byte"
    );

    // Verify separate direct, tor, and dual profile sections exist in committed HISTORY.md.
    assert!(committed.contains("### Profile: `direct` (`pr_smoke`)"));
    assert!(committed.contains("### Profile: `tor` (`pr_smoke`)"));
    assert!(committed.contains("### Profile: `direct` (`full_adr`)"));
    assert!(committed.contains("### Profile: `tor` (`full_adr`)"));
    assert!(committed.contains("### Profile: `dual` (`full_adr`)"));
    assert!(committed.contains("### Profile: `dual` (`holdout`)"));

    // 3. --check detects drift when a single line is altered and exits non-zero.
    let drifted = text_a.replacen("Stage 1 PR smoke baseline", "Stage 1 drifted baseline", 1);
    assert_ne!(drifted, text_a);
    fs::write(&gen_a, drifted.as_bytes()).unwrap();

    let drift_out = run_cli(&[
        "history",
        "--records-dir",
        mirror_dir.join("records").to_str().unwrap(),
        "--thresholds",
        mirror_dir.join("thresholds.json").to_str().unwrap(),
        "--out",
        gen_a.to_str().unwrap(),
        "--check",
    ]);
    assert!(
        !drift_out.status.success(),
        "history --check must fail when HISTORY.md drifts"
    );
    let stderr = String::from_utf8_lossy(&drift_out.stderr);
    assert!(
        stderr.contains("out of sync") && stderr.contains("first difference at line"),
        "expected actionable drift message, got: {stderr}"
    );

    // 4. --check fails cleanly when --out does not exist (and does not create it).
    let missing = mirror_dir.join("MISSING.md");
    let missing_out = run_cli(&[
        "history",
        "--records-dir",
        mirror_dir.join("records").to_str().unwrap(),
        "--thresholds",
        mirror_dir.join("thresholds.json").to_str().unwrap(),
        "--out",
        missing.to_str().unwrap(),
        "--check",
    ]);
    assert!(!missing_out.status.success());
    assert!(!missing.exists());
}

trait JsonObjectMutExt {
    fn as_object_mut_unchecked(&mut self) -> &mut BTreeMap<String, JsonValue>;
    fn at(&self, path: &[&str]) -> &JsonValue;
}

impl JsonObjectMutExt for JsonValue {
    fn as_object_mut_unchecked(&mut self) -> &mut BTreeMap<String, JsonValue> {
        match self {
            Self::Object(map) => map,
            other => panic!("expected JSON object, got {other:?}"),
        }
    }

    fn at(&self, path: &[&str]) -> &JsonValue {
        let mut cur = self;
        for &key in path {
            cur = cur
                .as_object()
                .unwrap_or_else(|| panic!("expected object before key '{key}'"))
                .get(key)
                .unwrap_or_else(|| panic!("missing JSON key '{key}'"));
        }
        cur
    }
}
