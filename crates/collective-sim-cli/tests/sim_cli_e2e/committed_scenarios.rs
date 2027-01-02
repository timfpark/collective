//! End-to-end validation, isolation, and determinism tests for committed
//! Full ADR, Stage 2 smoke, and Holdout scenario manifests.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use collective_host::RetireMode;

use crate::config::{
    self, DatasetSpec, EditMutationSpec, HostSelectionSpec, LoadedLinkProfile, LoadedScenario,
};
use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, discover_committed_json_files, repo_root, run_cli,
    sha256_hex_file,
};

#[test]
fn committed_full_adr_scenarios_statically_validate_schema_coverage_and_pairing() {
    let root = repo_root();
    let full_dir = root.join("scenarios/full");
    let profiles_dir = root.join("scenarios/profiles");
    assert!(
        full_dir.join("README.md").is_file(),
        "scenarios/full/README.md must exist"
    );

    let mut profile_cohorts: BTreeMap<&str, BTreeMap<String, ()>> = BTreeMap::new();
    for prof in ["direct", "tor", "dual"] {
        let path = profiles_dir.join(format!("{prof}.json"));
        let raw = fs::read_to_string(&path).expect("read committed profile");
        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw);
        let cohorts = parsed.obj()["cohorts"]
            .obj()
            .keys()
            .map(|k| (k.clone(), ()))
            .collect();
        profile_cohorts.insert(prof, cohorts);
    }

    let mut paths: Vec<PathBuf> = fs::read_dir(&full_dir)
        .expect("read scenarios/full")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|ext| ext == "json"))
        .collect();
    paths.sort();
    assert!(
        (4..=6).contains(&paths.len()),
        "expected lean 4..=6 Full ADR scenarios, found {}",
        paths.len()
    );

    let expected_seeds: Vec<u64> = (10_000..=10_019).collect();
    let mut manifests: BTreeMap<String, TestJson> = BTreeMap::new();
    let (mut d1, mut d2, mut d3, mut d4) = (false, false, false, false);
    let (mut diamonds, mut leaves_4k, mut in_place, mut prepend) = (false, false, false, false);
    let (mut dep_30pct_pub, mut diurnal_daily, mut correlated_waves) = (false, false, false);

    for path in &paths {
        let raw = fs::read_to_string(path).expect("read full scenario manifest");
        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw);
        let obj = parsed.obj();
        let name = obj["name"].as_str().to_owned();
        assert_eq!(obj["schema_version"].as_u64(), 1, "{name}: schema_version");
        assert_eq!(obj["suite"].as_str(), "full_adr", "{name}: suite");
        assert_eq!(
            obj["seed_set_id"].as_str(),
            "full-adr-v1",
            "{name}: seed_set_id"
        );
        let seeds: Vec<u64> = obj["seeds"].arr().iter().map(TestJson::as_u64).collect();
        assert_eq!(seeds, expected_seeds, "{name}: seeds must be 10000..=10019");
        assert!(
            !obj["sources"].arr().is_empty() && !obj["description"].as_str().trim().is_empty(),
            "{name}: requires non-empty sources and description"
        );

        let hosts = obj["hosts"].obj();
        let count = hosts["count"].as_u64();
        assert!(
            (100..=250).contains(&count),
            "{name}: hosts.count={count} outside 100..=250"
        );
        let mut cohort_sum = 0u64;
        for c in hosts["cohorts"].arr() {
            let cname = c.obj()["cohort"].as_str();
            cohort_sum += c.obj()["count"].as_u64();
            for (prof, cmap) in &profile_cohorts {
                assert!(
                    cmap.contains_key(cname),
                    "{name}: cohort '{cname}' incompatible with profile '{prof}'"
                );
            }
        }
        assert_eq!(cohort_sum, count, "{name}: cohort counts must match count");

        if obj.contains_key("workload") {
            d1 = true;
        }
        if let Some(dag) = obj.get("dag").map(TestJson::obj) {
            d3 = true;
            if dag.get("leaf_bytes").map(TestJson::as_u64) == Some(4096) {
                leaves_4k = true;
            }
            if let Some(sh) = dag.get("sharing").map(TestJson::obj)
                && sh.contains_key("shared_subtrees")
                && sh.contains_key("shared_leaves")
                && sh["subtree_share_bps"].as_u64() > 0
                && sh["leaf_share_bps"].as_u64() > 0
            {
                diamonds = true;
            }
        }
        if let Some(edits) = obj.get("edits").map(TestJson::arr) {
            d4 |= !edits.is_empty();
            for e in edits {
                match e.obj().get("mutation").map(TestJson::as_str) {
                    None | Some("in_place") => in_place = true,
                    Some("prepend_insert") => prepend = true,
                    _ => {}
                }
            }
        }
        if let Some(deps) = obj.get("departures").map(TestJson::arr) {
            d2 |= !deps.is_empty();
            let mut explicit_with_pub = false;
            for dep in deps {
                let dobj = dep.obj();
                if dobj.get("fraction_bps").map(TestJson::as_u64) == Some(3000)
                    && dobj
                        .get("include_original_publisher")
                        .is_some_and(TestJson::as_bool)
                {
                    dep_30pct_pub = true;
                }
                if let Some(hl) = dobj.get("hosts").map(TestJson::arr)
                    && hl.iter().any(|h| h.as_u64() == 0)
                {
                    explicit_with_pub = true;
                }
            }
            if explicit_with_pub && deps.len() >= 2 && obj.contains_key("sleep_outages") {
                correlated_waves = true;
            }
        }
        if let Some(sleeps) = obj.get("sleep_outages").map(TestJson::arr)
            && sleeps
                .iter()
                .any(|s| s.obj().contains_key("repeat_interval_ms"))
            && obj["windows"].obj()["measurement_ms"].as_u64() >= 21_600_000
        {
            diurnal_daily = true;
        }
        manifests.insert(name, parsed);
    }

    assert!(
        d1 && d2 && d3 && d4,
        "suite must cover Dimensions 1-4 (d1={d1}, d2={d2}, d3={d3}, d4={d4})"
    );
    assert!(
        diamonds
            && leaves_4k
            && in_place
            && prepend
            && dep_30pct_pub
            && diurnal_daily
            && correlated_waves,
        "missing required Stage 2 workload coverage"
    );

    // Matched tight-budget retirement pair must be identical except name, description, and mode.
    let unpin = manifests["full-retire-unpin-only"].obj();
    let collect = manifests["full-retire-collect-unreferenced"].obj();
    assert_eq!(unpin.len(), collect.len());
    for (k, uv) in unpin {
        if k == "name" || k == "description" || k == "edition_retirements" {
            continue;
        }
        assert_eq!(uv, &collect[k], "matched retirement key '{k}' must match");
    }
    assert!(unpin["replication"].obj()["discover_roots_from_peers"].as_bool());
    let u_rets = unpin["edition_retirements"].arr();
    let c_rets = collect["edition_retirements"].arr();
    assert_eq!(u_rets.len(), c_rets.len());
    assert!(!u_rets.is_empty());
    for (u, c) in u_rets.iter().zip(c_rets.iter()) {
        let (uo, co) = (u.obj(), c.obj());
        assert_eq!(uo.len(), co.len(), "matched retirement fields must match");
        assert_eq!(uo["mode"].as_str(), "unpin_only");
        assert_eq!(co["mode"].as_str(), "collect_unreferenced");
        assert!(uo["grace_period_ms"].as_u64() > 0 && uo["untrack_root"].as_bool());
        for (rk, rv) in uo {
            if rk != "mode" {
                assert_eq!(rv, &co[rk], "matched retirement field '{rk}' must match");
            }
        }
    }
}

#[test]
fn committed_full_adr_matched_retirement_sample_runs_direct_tor_dual_deterministically() {
    let root = repo_root();
    let dir = TempTestDir::new("full-adr-matched-retirement-sample");
    let out_path = dir.path("full-sample.json");

    let jobs = std::thread::available_parallelism()
        .map_or(4, |n| n.get().clamp(2, 8))
        .to_string();
    let res = run_cli(&[
        "full",
        "--scenarios-dir",
        root.join("scenarios/full").to_str().unwrap(),
        "--profiles-dir",
        root.join("scenarios/profiles").to_str().unwrap(),
        "--scenario",
        "full-retire-unpin-only",
        "--scenario",
        "full-retire-collect-unreferenced",
        "--seeds",
        "10000",
        "--jobs",
        &jobs,
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        res.status.success(),
        "bounded full sample failed:\nstderr={}",
        String::from_utf8_lossy(&res.stderr)
    );

    let parsed =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&out_path).unwrap());
    let prov = parsed.obj()["provenance"].obj();
    assert_eq!(prov["suite"].as_str(), "full_adr");
    assert_eq!(prov["seed_set_id"].as_str(), "full-adr-v1");

    let scenarios = parsed.obj()["scenarios"].obj();
    let unpin_profs = scenarios["full-retire-unpin-only"].obj();
    let collect_profs = scenarios["full-retire-collect-unreferenced"].obj();
    assert_eq!(unpin_profs.len(), 3);
    assert_eq!(collect_profs.len(), 3);

    let mut direct_ttfp_p50_ns = 0u64;
    let mut tor_ttfp_p50_ns = 0u64;

    for prof in ["direct", "tor", "dual"] {
        let u_entry = unpin_profs[prof].obj();
        let c_entry = collect_profs[prof].obj();
        for (label, entry) in [("unpin", u_entry), ("collect", c_entry)] {
            let safety = entry["safety_invariants"].obj();
            assert!(safety["all_passed"].as_bool(), "{label}/{prof} safety");
            assert!(
                safety["duplicate_seed_trace_check"].obj()["all_passed"].as_bool(),
                "{label}/{prof} duplicate-seed determinism"
            );
            let dims = entry["dimensions"].obj();
            let os = dims["opening_speed"].obj()["metrics"].obj();
            assert_eq!(
                os["read_success_rate"].obj()["median"].as_f64(),
                1.0,
                "{label}/{prof} post-retirement shared & edited reads must succeed 100%"
            );
            assert!(!os["ttfp_p95_ms"].obj()["censored"].as_bool());
            assert!(dims["edit_cost"].obj()["edit_converged"].as_bool());
            assert!(
                dims["hosting_cost"].obj()["metrics"].obj()["storage_gb_per_useful_gb"].obj()
                    ["median"]
                    .as_f64()
                    > 0.0
            );
        }

        let p50_ns =
            c_entry["dimensions"].obj()["opening_speed"].obj()["metrics"].obj()["ttfp_p50_ms"]
                .obj()["median_ns"]
                .as_u64();
        if prof == "direct" {
            direct_ttfp_p50_ns = p50_ns;
        } else if prof == "tor" {
            tor_ttfp_p50_ns = p50_ns;
        }

        let u_ret = u_entry["dimensions"].obj()["hosting_cost"].obj()["diagnostics"].obj()
            ["edition_retirements"]
            .obj();
        let c_ret = c_entry["dimensions"].obj()["hosting_cost"].obj()["diagnostics"].obj()
            ["edition_retirements"]
            .obj();
        let u_reclaimed = u_ret["total_bytes_reclaimed"].obj()["median"].as_u64();
        let u_orphaned = u_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64();
        let c_reclaimed = c_ret["total_bytes_reclaimed"].obj()["median"].as_u64();
        let c_orphaned = c_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64();
        assert_eq!(u_reclaimed, 0);
        assert!(u_orphaned > 0);
        assert_eq!(c_reclaimed, u_orphaned);
        assert_eq!(c_orphaned, 0);
        assert!(c_ret["total_objects_deleted"].obj()["median"].as_u64() > 0);

        let u_pg = u_ret["post_grace_storage_gb_per_useful_gb"].obj();
        let c_pg = c_ret["post_grace_storage_gb_per_useful_gb"].obj();
        assert_eq!(
            u_pg["per_seed_byte_ns"].arr()[0].arr()[1].as_u128(),
            c_pg["per_seed_byte_ns"].arr()[0].arr()[1].as_u128(),
            "{prof}: matched post-grace U_corpus denominator must match"
        );
        assert!(
            c_pg["median"].as_f64() < u_pg["median"].as_f64(),
            "{prof}: collect_unreferenced post-grace storage must be strictly lower than unpin_only"
        );
    }

    assert!(
        tor_ttfp_p50_ns > direct_ttfp_p50_ns,
        "Tor p50 ({tor_ttfp_p50_ns}ns) must exceed direct p50 ({direct_ttfp_p50_ns}ns)"
    );
}

#[test]
fn committed_stage2_smoke_scenario_runs_deterministically_across_direct_and_tor() {
    let root = repo_root();
    let scenario_path = root.join("scenarios/smoke/stage2-edits-and-departures.json");
    let raw_manifest = fs::read_to_string(&scenario_path).expect("read stage2 smoke manifest");
    let manifest = TestJson::parse_and_assert_canonical_key_order(&raw_manifest);
    let mobj = manifest.obj();
    assert_eq!(mobj["schema_version"].as_u64(), 1);
    assert_eq!(mobj["name"].as_str(), "stage2-edits-and-departures");
    assert_eq!(mobj["suite"].as_str(), "pr_smoke");
    assert_eq!(mobj["seed_set_id"].as_str(), "pr-smoke-v1");
    assert!(!mobj["sources"].arr().is_empty());
    let seeds: Vec<u64> = mobj["seeds"].arr().iter().map(TestJson::as_u64).collect();
    assert_eq!(seeds, vec![1000, 1001, 1002, 1003, 1004]);
    assert!((20..=40).contains(&mobj["hosts"].obj()["count"].as_u64()));
    let cohorts: Vec<&str> = mobj["hosts"].obj()["cohorts"]
        .arr()
        .iter()
        .map(|c| c.obj()["cohort"].as_str())
        .collect();
    for req in ["fiber", "broadband", "nat_broadband", "mobile"] {
        assert!(cohorts.contains(&req), "missing cohort {req}");
    }

    let dir = TempTestDir::new("stage2-smoke-committed");
    let scenario_sha = sha256_hex_file(&scenario_path);
    let mut ttfp_p50_by_profile = BTreeMap::new();

    for profile_name in ["direct", "tor"] {
        let profile_path = root.join(format!("scenarios/profiles/{profile_name}.json"));
        let outputs = [
            dir.path(&format!("{profile_name}-1.json")),
            dir.path(&format!("{profile_name}-2.json")),
        ];
        for out_path in &outputs {
            let res = run_cli(&[
                "run",
                "--scenario",
                scenario_path.to_str().unwrap(),
                "--profile",
                profile_path.to_str().unwrap(),
                "--seeds",
                "1000",
                "--output",
                out_path.to_str().unwrap(),
            ]);
            assert!(
                res.status.success(),
                "stage2 {profile_name} failed:\n{}",
                String::from_utf8_lossy(&res.stderr)
            );
        }
        let raw1 = fs::read_to_string(&outputs[0]).expect("read run1");
        assert_eq!(
            raw1,
            fs::read_to_string(&outputs[1]).expect("read run2"),
            "separate-process {profile_name} runs diverged on seed 1000"
        );

        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw1);
        let prov = parsed.obj()["provenance"].obj();
        assert_eq!(prov["scenario_manifest_sha256"].as_str(), scenario_sha);
        assert_eq!(
            prov["link_profile_sha256"].as_str(),
            sha256_hex_file(&profile_path)
        );

        let entry = parsed.obj()["scenarios"].obj()["stage2-edits-and-departures"].obj()
            [profile_name]
            .obj();
        let safety = entry["safety_invariants"].obj();
        assert!(safety["all_passed"].as_bool());
        for inv in [
            "corrupt_accepted_count",
            "storage_budget_violations",
            "pinned_eviction_count",
        ] {
            assert_eq!(safety[inv].obj()["total"].as_u64(), 0, "{inv} violated");
        }

        let dims = entry["dimensions"].obj();
        for active in ["opening_speed", "durability", "hosting_cost", "edit_cost"] {
            assert_eq!(dims[active].obj()["status"].as_str(), "active");
        }
        for inactive in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
            assert_eq!(dims[inactive].obj()["status"].as_str(), "not_yet_active");
        }

        let osm = dims["opening_speed"].obj()["metrics"].obj();
        let (rsr, p50, p95, amp) = (
            osm["read_success_rate"].obj()["median"].as_f64(),
            osm["ttfp_p50_ms"].obj()["median"].as_f64(),
            osm["ttfp_p95_ms"].obj()["median"].as_f64(),
            osm["read_bandwidth_amplification"].obj()["median"].as_f64(),
        );
        assert!(rsr.is_finite() && rsr > 0.9 && rsr <= 1.0 && amp.is_finite() && amp >= 1.0);
        assert!(p50.is_finite() && p50 > 0.0 && p95.is_finite() && p95 >= p50);
        assert!(
            !osm["ttfp_p50_ms"].obj()["censored"].as_bool()
                && !osm["ttfp_p95_ms"].obj()["censored"].as_bool()
        );
        ttfp_p50_by_profile.insert(profile_name, p50);

        let dur = dims["durability"].obj();
        let durm = dur["metrics"].obj();
        assert!(dur["recovery_completed"].as_bool() && dur["recovery_scope"].as_str() == "full");
        assert_eq!(durm["data_loss_fraction"].obj()["median"].as_f64(), 0.0);
        let rec_s = durm["recovery_time_s"].obj()["median"].as_f64();
        let k2_s = durm["time_below_k2_s"].obj()["median"].as_f64();
        assert!(rec_s.is_finite() && rec_s >= 0.0 && k2_s.is_finite() && k2_s >= 0.0);
        assert!(
            dur["diagnostics"].obj()["departed_original_publisher_per_seed"].arr()[0].as_bool()
        );

        let hc = dims["hosting_cost"].obj();
        let hcm = hc["metrics"].obj();
        let storage_gb = hcm["storage_gb_per_useful_gb"].obj()["median"].as_f64();
        let traffic_gb = hcm["traffic_gb_per_useful_gb"].obj()["median"].as_f64();
        let ctrl = hc["diagnostics"].obj()["control_traffic_fraction"].obj()["median"].as_f64();
        assert!(
            storage_gb.is_finite()
                && storage_gb >= 1.0
                && traffic_gb.is_finite()
                && traffic_gb > 0.0
        );
        assert!(ctrl.is_finite() && ctrl > 0.0 && ctrl < 1.0);

        let ec = dims["edit_cost"].obj();
        let ecm = ec["metrics"].obj();
        assert!(ec["edit_converged"].as_bool());
        assert_eq!(
            ecm["shards_changed_per_edit_p50"].obj()["unit"].as_str(),
            "objects_pre_sharding"
        );
        let c50 = ecm["shards_changed_per_edit_p50"].obj()["median"].as_u64();
        let c95 = ecm["shards_changed_per_edit_p95"].obj()["median"].as_u64();
        let b50 = ecm["bytes_sent_per_edit_p50"].obj()["median"].as_u64();
        let b95 = ecm["bytes_sent_per_edit_p95"].obj()["median"].as_u64();
        let t50 = ecm["edit_propagation_time_p50_s"].obj()["median"].as_f64();
        let t95 = ecm["edit_propagation_time_p95_s"].obj()["median"].as_f64();
        assert!(c50 >= 1 && c95 >= c50 && b50 > 0 && b95 >= b50);
        assert!(t50.is_finite() && t50 > 0.0 && t95.is_finite() && t95 >= t50);
    }

    assert!(ttfp_p50_by_profile["tor"] > ttfp_p50_by_profile["direct"]);
}

#[test]
fn holdout_manifests_static_validation_and_isolation() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let holdout_dir = repo_root.join("scenarios/holdout");
    let profiles_dir = repo_root.join("scenarios/profiles");
    let smoke_dir = repo_root.join("scenarios/smoke");
    let full_dir = repo_root.join("scenarios/full");

    assert!(
        holdout_dir.join("README.md").is_file(),
        "scenarios/holdout/README.md must exist"
    );

    let profiles: Vec<LoadedLinkProfile> = ["direct", "tor", "dual"]
        .iter()
        .map(|name| {
            LoadedLinkProfile::from_path(&profiles_dir.join(format!("{name}.json")))
                .expect("committed link profile must parse")
        })
        .collect();

    let mut other_suite_seeds = BTreeSet::new();
    for dir in [&smoke_dir, &full_dir] {
        if dir.is_dir() {
            for path in discover_committed_json_files(dir) {
                let loaded = LoadedScenario::from_path(&path).expect("committed suite manifest");
                assert_ne!(
                    loaded.manifest.suite,
                    "holdout",
                    "non-holdout directory '{}' must not contain holdout manifests",
                    dir.display()
                );
                if let Some(seeds) = loaded.manifest.seeds {
                    other_suite_seeds.extend(seeds);
                }
            }
        }
    }

    let holdout_paths = discover_committed_json_files(&holdout_dir);
    assert!(
        !holdout_paths.is_empty(),
        "scenarios/holdout/ must contain committed Stage 2 Holdout manifests"
    );

    let expected_seeds: Vec<u64> = (90000..=90019).collect();
    let mut holdout_names = BTreeSet::new();
    let (mut has_open, mut has_dur, mut has_host, mut has_edit) = (false, false, false, false);
    let (mut has_harsh_mobile, mut has_multi_wave, mut has_correlated, mut has_sharing) =
        (false, false, false, false);
    let (mut has_in_place, mut has_prepend, mut has_unpin, mut has_collect) =
        (false, false, false, false);
    let mut has_daily_window_and_sleep = false;
    let mut loaded_by_name: BTreeMap<String, config::ScenarioManifest> = BTreeMap::new();

    for path in &holdout_paths {
        let raw = fs::read_to_string(path).expect("read holdout manifest");
        let _ = TestJson::parse_and_assert_canonical_key_order(&raw);
        let loaded = LoadedScenario::from_path(path).unwrap_or_else(|e| {
            panic!("invalid holdout manifest '{}': {e}", path.display());
        });
        let m = &loaded.manifest;
        assert!(
            holdout_names.insert(m.name.clone()),
            "duplicate holdout name '{}'",
            m.name
        );
        assert_eq!(m.suite, "holdout");
        assert_eq!(m.seed_set_id.as_deref(), Some("holdout-v1"));
        assert!(
            !m.sources.is_empty() && m.sources.iter().all(|s| !s.trim().is_empty()),
            "holdout manifest '{}' must declare non-empty sources",
            m.name
        );
        assert_eq!(
            m.seeds.as_deref(),
            Some(expected_seeds.as_slice()),
            "holdout manifest '{}' must declare seeds 90000..=90019",
            m.name
        );
        for &seed in &expected_seeds {
            assert!(!(1_000..=1_099).contains(&seed));
            assert!(!(10_000..=10_999).contains(&seed));
            assert!(
                !other_suite_seeds.contains(&seed),
                "holdout seed {seed} overlaps committed smoke/full manifest seeds"
            );
        }
        for profile in &profiles {
            m.validate_against_profile(&profile.config)
                .unwrap_or_else(|e| {
                    panic!(
                        "holdout '{}' incompatible with profile '{}': {e}",
                        m.name, profile.config.name
                    )
                });
        }

        has_open |= m.has_opening_speed();
        has_dur |= m.has_stage2_durability();
        has_host |= m.has_stage2_hosting_cost();
        has_edit |= m.has_stage2_edit_cost();
        has_harsh_mobile |= m.hosts.honest_hosts.iter().any(|h| {
            h.cohort.as_deref() == Some("mobile")
                && h.link_overrides.max_jitter.is_some()
                && h.link_overrides.drop_rate.is_some()
                && h.link_overrides.mid_stream_drop_rate.is_some()
        });
        has_multi_wave |= m.departures.len() >= 2;
        has_correlated |= m
            .departures
            .iter()
            .any(|d| matches!(d.selection, HostSelectionSpec::Explicit(ref ids) if ids.len() >= 2));
        has_sharing |= matches!(&m.dataset, DatasetSpec::Dag(dag) if dag.sharing.is_some());
        has_in_place |= m
            .edits
            .iter()
            .any(|e| matches!(e.mutation, EditMutationSpec::InPlace));
        has_prepend |= m
            .edits
            .iter()
            .any(|e| matches!(e.mutation, EditMutationSpec::PrependInsert { .. }));
        has_unpin |= m
            .edition_retirements
            .iter()
            .any(|r| r.mode == RetireMode::UnpinOnly);
        has_collect |= m
            .edition_retirements
            .iter()
            .any(|r| r.mode == RetireMode::CollectUnreferenced);
        has_daily_window_and_sleep |=
            m.windows.measurement.as_nanos() >= 21_600_000_000_000 && !m.sleep_outages.is_empty();
        loaded_by_name.insert(m.name.clone(), loaded.manifest);
    }

    assert!(has_open && has_dur && has_host && has_edit);
    assert!(has_harsh_mobile && has_multi_wave && has_correlated && has_sharing);
    assert!(has_in_place && has_prepend && has_unpin && has_collect && has_daily_window_and_sleep);

    let unpin_m = loaded_by_name
        .get("holdout-retirement-unpin-only")
        .expect("matched unpin_only holdout manifest");
    let collect_m = loaded_by_name
        .get("holdout-retirement-collect-unreferenced")
        .expect("matched collect_unreferenced holdout manifest");
    assert_eq!(unpin_m.windows, collect_m.windows);
    assert_eq!(unpin_m.hosts, collect_m.hosts);
    assert_eq!(unpin_m.dataset, collect_m.dataset);
    assert_eq!(unpin_m.replication, collect_m.replication);
    assert_eq!(unpin_m.edits, collect_m.edits);
    assert_eq!(unpin_m.workload, collect_m.workload);
    assert_eq!(
        unpin_m.edition_retirements.len(),
        collect_m.edition_retirements.len()
    );

    // Holdout isolation: `smoke` and `full` refuse scenarios/holdout before loading,
    // and default `smoke` discovery never discovers committed holdout scenarios.
    for subcmd in ["smoke", "full"] {
        let res = run_cli(&[
            subcmd,
            "--scenarios-dir",
            holdout_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
        ]);
        assert!(!res.status.success(), "{subcmd} must refuse holdout dir");
        assert!(
            String::from_utf8_lossy(&res.stderr).contains("refusing to load holdout directory"),
            "unexpected stderr for {subcmd}: {}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    let first_holdout = holdout_names
        .iter()
        .next()
        .expect("non-empty holdout names");
    let smoke_default = Command::new(BIN_PATH)
        .current_dir(&repo_root)
        .args(["smoke", "--scenario", first_holdout])
        .output()
        .expect("spawn default smoke discovery");
    assert!(
        !smoke_default.status.success(),
        "default smoke must never discover holdout scenario '{first_holdout}'"
    );
    let smoke_stderr = String::from_utf8_lossy(&smoke_default.stderr);
    assert!(smoke_stderr.contains("not found"));
    let available_part = smoke_stderr
        .split("available scenarios:")
        .nth(1)
        .expect("available scenarios list in stderr");
    for name in &holdout_names {
        assert!(
            !available_part.contains(name),
            "default smoke unexpectedly discovered holdout scenario '{name}': {smoke_stderr}"
        );
    }
}

#[test]
#[ignore = "ADR 0008 Holdout acceptance/milestone gate only; never run in default cargo test"]
fn holdout_acceptance_gate_extra_seeds_over_committed_manifests() {
    let dir = TempTestDir::new("holdout-acceptance-gate");
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let holdout_dir = repo_root.join("scenarios/holdout");
    let profiles_dir = repo_root.join("scenarios/profiles");
    let out_path = dir.path("holdout-gate.json");
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get().min(8))
        .to_string();

    let res = run_cli(&[
        "holdout",
        "--scenarios-dir",
        holdout_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--seeds",
        "90000",
        "--extra-seeds",
        "95000",
        "--jobs",
        &jobs,
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        res.status.success(),
        "holdout acceptance gate failed:\nstderr={}",
        String::from_utf8_lossy(&res.stderr)
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&out_path).expect("read holdout gate json"),
    );
    let prov = parsed.obj()["provenance"].obj();
    assert_eq!(prov["suite"].as_str(), "holdout");
    assert_eq!(prov["seed_set_id"].as_str(), "holdout-v1");
    let seeds: Vec<u64> = prov["seeds"].arr().iter().map(TestJson::as_u64).collect();
    assert_eq!(seeds, vec![90000, 95000]);

    let scenarios_obj = parsed.obj()["scenarios"].obj();
    let expected_count = discover_committed_json_files(&holdout_dir).len();
    assert_eq!(scenarios_obj.len(), expected_count);

    for (scen_name, profiles_val) in scenarios_obj {
        let profiles_obj = profiles_val.obj();
        for prof in ["direct", "tor", "dual"] {
            let entry = profiles_obj
                .get(prof)
                .unwrap_or_else(|| panic!("missing profile '{prof}' for '{scen_name}'"))
                .obj();
            assert!(
                entry["safety_invariants"].obj()["all_passed"].as_bool(),
                "safety invariants failed for {scen_name}/{prof}"
            );
            let dup_check = entry["safety_invariants"].obj()["duplicate_seed_trace_check"].obj();
            assert!(
                dup_check["all_passed"].as_bool(),
                "duplicate-seed trace check failed for {scen_name}/{prof}"
            );
            assert!(dup_check["per_seed"].obj()["90000"].as_bool());
            assert!(dup_check["per_seed"].obj()["95000"].as_bool());
            let dims = entry["dimensions"].obj();
            if dims["opening_speed"].obj()["status"].as_str() == "active" {
                let om = dims["opening_speed"].obj()["metrics"].obj();
                assert!(om["read_success_rate"].obj()["median"].as_f64() > 0.0);
                assert!(!om["ttfp_p50_ms"].obj()["median"].is_null());
            }
            if dims["durability"].obj()["status"].as_str() == "active" {
                assert!(
                    dims["durability"].obj()["recovery_completed"].as_bool(),
                    "durability did not recover for {scen_name}/{prof}"
                );
                assert_eq!(
                    dims["durability"].obj()["metrics"].obj()["data_loss_fraction"].obj()["worst"]
                        .as_f64(),
                    0.0,
                    "data_loss_fraction > 0 for {scen_name}/{prof}"
                );
            }
            if dims["edit_cost"].obj()["status"].as_str() == "active" {
                assert!(
                    dims["edit_cost"].obj()["edit_converged"].as_bool(),
                    "edits did not converge for {scen_name}/{prof}"
                );
            }
        }
    }

    for prof in ["direct", "tor", "dual"] {
        let unpin_ret = scenarios_obj["holdout-retirement-unpin-only"].obj()[prof].obj()
            ["dimensions"]
            .obj()["hosting_cost"]
            .obj()["diagnostics"]
            .obj()["edition_retirements"]
            .obj();
        let collect_ret = scenarios_obj["holdout-retirement-collect-unreferenced"].obj()[prof]
            .obj()["dimensions"]
            .obj()["hosting_cost"]
            .obj()["diagnostics"]
            .obj()["edition_retirements"]
            .obj();
        assert_eq!(
            unpin_ret["total_bytes_reclaimed"].obj()["median"].as_u64(),
            0
        );
        assert!(
            unpin_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64() > 0,
            "unpin_only must retain uncollected orphan bytes on {prof}"
        );
        assert!(
            collect_ret["total_bytes_reclaimed"].obj()["median"].as_u64() > 0,
            "collect_unreferenced must reclaim physical bytes on {prof}"
        );
        assert_eq!(
            collect_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64(),
            0,
            "collect_unreferenced must leave zero orphan bytes on {prof}"
        );
        assert!(
            collect_ret["post_grace_storage_gb_per_useful_gb"].obj()["median"].as_f64()
                < unpin_ret["post_grace_storage_gb_per_useful_gb"].obj()["median"].as_f64(),
            "collect_unreferenced must reduce post-grace storage ratio on {prof}"
        );
    }
}
