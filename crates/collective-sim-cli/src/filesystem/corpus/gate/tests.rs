use std::cell::RefCell;

use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::*;
use crate::cli::{CliCommand, parse_cli_args};
use crate::filesystem::corpus::{Answer, Edit, Op, Origin, SCAN, Source, WINDOW};

fn map(value: &Json) -> &BTreeMap<String, Json> {
    value.as_object().unwrap()
}

fn array(value: &Json) -> &[Json] {
    value.as_array().unwrap()
}

#[test]
fn only_the_explicit_gate_accepts_complete_disjoint_draws() {
    let parse = |list| {
        parse_cli_args([
            "filesystem-experiment",
            "holdout",
            "--frozen-full",
            "full.json",
            "--output",
            "held.json",
            "--extra-seeds",
            list,
        ])
    };
    for invalid in [
        "1099,30000..=30018",
        "10999,30000..=30018",
        "90019,30000..=30018",
        "30000..=30018,30018",
        "30000..=30018",
        "30000..=30020",
        "102,30000..=30018", // 2*102+1 would reuse the public data seed.
        "142,30000..=30018",
        "30000..=30018,18446744073709551615",
    ] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
    let CliCommand::FilesystemEvidence(args) = parse("30019,30000..=30018").unwrap() else {
        panic!("expected filesystem gate");
    };
    let extra = args.protected.unwrap().extra;
    let stress = Trial::Directory(Case::Million);
    assert_eq!(Batch::Unseen(&extra).selected(stress), [30000]);
    for batch in [Batch::Full, Batch::Locked, Batch::Unseen(&extra)] {
        assert_eq!(batch.selected(stress).len(), 1);
        assert_eq!(batch.raw_names().collect::<BTreeSet<_>>().len(), 9 * 20 + 1);
    }
    for args in [
        &["full", "--seeds=10000", "--output=a"][..],
        &["full", "--case=sizes", "--output=a"],
        &["holdout", "--extra-seeds=30000..=30019", "--output=a"],
        &["holdout", "--frozen-full=a", "--output=b"],
        &[
            "holdout",
            "--extra-seeds=30000..=30019",
            "--frozen-full=a",
            "--output=a",
        ],
        &["--case=sizes", "--seeds=10000"],
        &["--case=trees", "--seeds=90000"],
        &["--case=combined", "--seeds=10000"],
    ] {
        assert!(parse_cli_args(["filesystem-experiment"].iter().chain(args).copied()).is_err());
    }
}

// Small public inputs, with real import, edit, proof and replay code. Never
// generate the stress fixture or open a protected suite in these tests.
fn miniature(case: Case, draw: Draw) -> Result<Workload, Error> {
    let mut w = Workload {
        draw,
        ..Workload::default()
    };
    match case {
        Case::Sizes => {
            w.add(
                "page_1025",
                Origin::Import(vec![(SCAN, Source::Binary(1025))]),
            )?;
        }
        Case::Trees => {
            w.add(
                "original",
                Origin::Import(vec![("shelf/scan.bin", Source::Binary(2 * WINDOW))]),
            )?;
        }
        Case::Combined => {
            let shelf = w.add("folder", Origin::Import(vec![("shelf", Source::Directory)]))?;
            w.add(
                "original",
                Origin::Change(
                    shelf,
                    Edit::Create("shelf/scan.bin", Source::Binary(2 * WINDOW)),
                ),
            )?;
        }
        Case::Quick => {
            w.add("names-256", Origin::Catalog(256))?;
        }
        Case::Million => {
            w.add("stress", Origin::Catalog(257))?;
        }
        _ => panic!("unexpected fixture"),
    }
    w.schedule(case)?;
    Ok(w)
}

fn links() -> Links {
    Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))
        .unwrap()
}

#[test]
fn paired_file_inputs_drive_the_actual_content_offsets_and_report_hashes() {
    let links = links();
    let dir = tempfile::tempdir().unwrap();
    let seeds = [37, 29];
    let batch = Batch::Unseen(&seeds);
    for case in [Case::Sizes, Case::Trees, Case::Combined] {
        let trial = Trial::Files(case);
        let full = Batch::Full.draw(trial, 10000).unwrap();
        assert_eq!((full.data, full.request), (205, 285));
        let result = batch
            .trial(trial, &links, Some(dir.path()), miniature)
            .unwrap();
        let rows = array(&map(&result)["runs"]);
        assert_ne!(
            map(&rows[0])["checkpoints_sha256"],
            map(&rows[1])["checkpoints_sha256"]
        );
        for (&seed, row) in seeds.iter().zip(rows) {
            let raw = fs::read_to_string(dir.path().join(batch.filename(trial, seed))).unwrap();
            assert_eq!(
                map(row)["output_sha256"],
                Json::string(sha256_hex(raw.as_bytes()))
            );
            let report = Json::parse(&raw).unwrap();
            let workload = &map(&report)["workload"];
            assert_eq!(
                map(row)["fixture_sha256"],
                Json::string(hash(workload).unwrap())
            );
            assert_eq!(map(workload)["paired_seeds"], seed_list(&[seed]));
            assert_eq!(map(row)["data_seed"], Json::uint(2 * seed));
            assert_eq!(map(row)["request_seed"], Json::uint(2 * seed + 1));
            let requests = &map(workload)["requests"];
            assert_eq!(
                map(row)["requests_sha256"],
                Json::string(hash(requests).unwrap())
            );
            let mut bytes = vec![
                0;
                if case != Case::Sizes {
                    2 * WINDOW
                } else {
                    1025
                }
            ];
            ChaCha20Rng::from_seed_u64(2 * seed).fill_bytes(&mut bytes);
            let expected = Answer::Bytes(bytes).json();
            assert!(
                array(requests)
                    .iter()
                    .any(|r| map(r)["expected"] == expected)
            );
            if case != Case::Sizes {
                let start = ChaCha20Rng::from_seed_u64(2 * seed + 1).gen_range_usize(0, WINDOW + 1);
                assert!(array(requests).iter().any(
                    |r| map(r)["op"] == Op::Range(start..start + WINDOW, "random_range").json()
                ));
            }
            if case == Case::Combined {
                let failures = array(&map(row)["failures"]);
                assert_eq!(failures.len(), 3 * 2 * 2);
                for outcome in ["unavailable", "corrupt_rejected"] {
                    assert!(
                        failures
                            .iter()
                            .any(|f| map(f)["outcome"] == Json::string(outcome))
                    );
                }
            }
        }
        let profiles = map(&map(&result)["profiles"]);
        assert_eq!(profiles.len(), 2);
        for network in ["direct", "tor"] {
            let deltas = array(&profiles[network])
                .iter()
                .filter_map(|cell| map(cell)["paired_delta_ms"].as_object())
                .collect::<Vec<_>>();
            assert!(!deltas.is_empty());
            assert!(deltas.iter().all(|d| d["seed_count"] == Json::uint(2)));
        }
    }
}

#[test]
fn structural_pairs_stay_fixed_and_the_small_stress_standin_is_not_scored() {
    let links = links();
    let batch = Batch::Unseen(&[37, 29]);
    for trial in [
        Trial::Directory(Case::Quick),
        Trial::Shards(Factor::InlineCutoff),
    ] {
        let result = batch.trial(trial, &links, None, miniature).unwrap();
        let rows = array(&map(&result)["runs"]);
        assert_eq!(
            map(&rows[0])["fixture_sha256"],
            map(&rows[1])["fixture_sha256"]
        );
        assert_ne!(
            map(&rows[0])["output_sha256"],
            map(&rows[1])["output_sha256"]
        );
    }
    let trial = Trial::Directory(Case::Million);
    let result = batch.trial(trial, &links, None, miniature).unwrap();
    let row = map(&result);
    assert_eq!(row["diagnostic_only"], Json::Bool(true));
    let [run] = array(&row["runs"]) else {
        panic!("expected one diagnostic")
    };
    assert_eq!(map(run)["seed"], Json::uint(29));
    assert_eq!(map(run)["request_seed"], Json::uint(285));
    assert_eq!(array(&map(run)["unsupported"]).len(), 1);
    for cells in map(&row["profiles"]).values() {
        assert!(!array(cells).is_empty());
        assert!(
            array(cells)
                .iter()
                .all(|c| !map(c).contains_key("paired_delta_ms"))
        );
    }
}

#[test]
fn a_failed_edit_withholds_only_its_network_comparison_and_profile_drift_is_fatal() {
    let links = links();
    let fixture = shards::prepare(Factor::InlineCutoff).unwrap();
    let trial = Trial::Shards(Factor::InlineCutoff);
    let mut observations = Observations::default();
    for seed in [37, 29] {
        let mut report = shards::measure(&fixture, &[seed], &links).unwrap().json;
        if seed == 29 {
            let Json::Object(root) = &mut report else {
                unreachable!()
            };
            let Some(Json::Array(pairs)) = root.get_mut("pairs") else {
                unreachable!()
            };
            let Json::Object(direct) = &mut pairs[0] else {
                unreachable!()
            };
            direct.insert(
                "candidate".into(),
                object([
                    ("failed_at", Json::string("early-insert")),
                    (
                        "edit_summary",
                        object([("edit_propagation_time_ns", Json::Null)]),
                    ),
                ]),
            );
        }
        let digest = sha256_hex(report.to_canonical_pretty().unwrap().as_bytes());
        assert!(
            observations
                .record(trial, seed, &Json::Null, &report, digest.clone())
                .is_err()
        );
        observations
            .record(trial, seed, &links.hashes(), &report, digest)
            .unwrap();
    }
    let result = observations.finish(trial, &[37, 29]).unwrap();
    let failed = &array(&map(&result)["runs"])[1];
    assert_eq!(
        map(&array(&map(failed)["failures"])[0])["failed_at"],
        Json::string("early-insert")
    );
    let profiles = map(&map(&result)["profiles"]);
    for network in ["direct", "tor"] {
        let candidate = array(&profiles[network])
            .iter()
            .map(map)
            .find(|cell| cell["control"] != cell["layout"])
            .unwrap();
        assert_eq!(candidate["paired_delta_ms"].is_null(), network == "direct");
        let times = array(&map(&candidate["latency_ms"])["per_seed_ns"]);
        assert_eq!(times.len(), 2);
        assert_eq!(times[1].is_null(), network == "direct");
    }
}

fn synthetic(batch: Batch<'_>) -> Json {
    let trials = Trial::all()
        .map(|trial| {
            let seeds = batch.selected(trial);
            let runs = seeds
                .iter()
                .map(|s| {
                    object([
                        ("seed", Json::uint(*s)),
                        ("output_sha256", Json::string(sha256_hex(&s.to_be_bytes()))),
                    ])
                })
                .collect();
            (
                trial.name(),
                object([("seeds", seed_list(seeds)), ("runs", Json::Array(runs))]),
            )
        })
        .collect();
    object([
        ("seed_set_id", Json::string(batch.id())),
        ("seeds", seed_list(batch.seeds())),
        ("trials", Json::Object(trials)),
    ])
}

#[test]
fn only_a_byte_identical_full_replay_unlocks_the_two_protected_batches() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = object([("build", Json::string("synthetic"))]);
    let mut args = Evidence {
        output: dir.path().join("full.json"),
        raw_dir: Some(dir.path().to_owned()),
        protected: None,
    };
    let frozen = collect(
        &args,
        &inputs,
        |batch, _| {
            assert_eq!(batch, Batch::Full);
            Ok(synthetic(batch))
        },
        |_| panic!("ordinary suites before replay"),
    )
    .unwrap();
    save(&args.output, &frozen).unwrap();
    assert!(args.check_paths(Batch::Full.raw_names()).is_err());
    assert!(save(&args.output, "replacement").is_err());
    args.protected = Some(Protected {
        frozen_full: args.output.clone(),
        extra: (30000..30020).collect(),
        jobs: 1,
    });
    args.output = dir.path().join("held.json");
    let drift = collect(
        &args,
        &inputs,
        |batch, raw| {
            assert_eq!(batch, Batch::Full);
            assert!(raw.is_none());
            let replay = synthetic(batch).to_canonical_compact().unwrap();
            let changed = replay.replace(
                &sha256_hex(&10000_u64.to_be_bytes()),
                &sha256_hex(b"different observation"),
            );
            Ok(Json::parse(&changed)?)
        },
        |_| panic!("drift unlocked protected suites"),
    )
    .unwrap_err();
    assert!(drift.to_string().contains("differs from replay"));

    let order = RefCell::new(Vec::new());
    let held = collect(
        &args,
        &inputs,
        |batch, raw| {
            assert_eq!(raw.is_some(), batch != Batch::Full);
            order.borrow_mut().push(batch.id());
            Ok(synthetic(batch))
        },
        |_| {
            order.borrow_mut().push("ordinary");
            Ok(Json::Bool(true))
        },
    )
    .unwrap();
    assert_eq!(
        *order.borrow(),
        [Batch::Full.id(), "ordinary", Batch::Locked.id(), UNSEEN]
    );
    let record = Json::parse(&held).unwrap();
    assert_eq!(
        map(&record)["frozen_full_sha256"],
        Json::string(sha256_hex(frozen.as_bytes()))
    );
    assert_ne!(map(&record)["holdout"], map(&record)["holdout_unseen"]);
    let invalid = frozen.replace("10019", "10018");
    for body in [
        "{",
        "{}",
        &held,
        &invalid,
        &frozen.replace("synthetic", "other"),
    ] {
        assert!(preflight(body.as_bytes(), &inputs).is_err());
    }
    args.output = dir.path().join(Batch::Locked.raw_names().next().unwrap());
    assert!(args.check_paths(Batch::Locked.raw_names()).is_err());
}
