use super::*;
use crate::cli::parse_cli_args;
use crate::filesystem::corpus::{Edit, Origin, Source, WINDOW, ready};
use std::path::Path;

#[test]
fn only_holdout_accepts_fresh_draws_and_no_tier_can_select_a_subset() {
    let parse = |tier: &str, flag: &str| {
        parse_cli_args([
            "filesystem-experiment",
            "adaptive",
            tier,
            "--run-dir=d",
            flag,
        ])
    };
    for invalid in [
        "--extra-seeds=1000,30000..=30018",
        "--extra-seeds=10000,30000..=30018",
        "--extra-seeds=90010,30000..=30018",
        "--extra-seeds=91059,30000..=30018",
        "--extra-seeds=102,30000..=30018",
        "--extra-seeds=30000..=30018,30000",
        "--extra-seeds=30000..=30018",
        "--extra-seeds=30000..=30020",
    ] {
        assert!(parse("holdout", invalid).is_err());
    }
    for tier in ["smoke", "full", "holdout", "verdict"] {
        assert!(parse(tier, "--seeds=1000").is_err());
        assert_eq!(
            parse(tier, "--extra-seeds=30000..=30019").is_ok(),
            tier == "holdout"
        );
    }
}

fn synthetic(tier: &'static str) -> archive::Evidence {
    let mut networks = BTreeMap::new();
    for (network, _) in PROFILES {
        let mut data = observe::Samples::default();
        for name in [
            "chunk-target",
            "inline-cutoff",
            "chunker",
            "parallel",
            "batch",
        ] {
            data.pairs.insert(name, vec![[Some(100), Some(90)]; 20]);
        }
        for limits in &mut data.layouts {
            limits.seeds = 20;
            limits.capacity = 20;
            limits.matched = 100;
        }
        networks.insert(network, data);
    }
    archive::Evidence {
        tier,
        seeds: match tier {
            "full" => Batch::Full.seeds().to_vec(),
            "locked" => Batch::Locked.seeds().to_vec(),
            _ => (30000..30020).collect(),
        },
        networks,
        digest: String::new(),
        slots: BTreeMap::new(),
    }
}

#[test]
fn partial_or_overlapping_evidence_cannot_be_rendered() {
    let mut batches = [synthetic("full"), synthetic("locked"), synthetic("unseen")];
    assert!(verdict::render(&Json::Null, &batches[..2], Json::Null).is_err());
    batches[2].seeds[0] = batches[1].seeds[0];
    assert!(verdict::render(&Json::Null, &batches, Json::Null).is_err());
    batches[2].seeds[0] = 30000;
    batches[0].seeds.pop();
    assert!(verdict::render(&Json::Null, &batches, Json::Null).is_err());
}

#[test]
fn exact_effect_required_on_both_networks_and_both_held_directions() {
    let mut batches = [synthetic("full"), synthetic("locked"), synthetic("unseen")];
    let score = |batches: &[archive::Evidence], name| {
        let verdict = verdict::render(&Json::Null, batches, Json::Null).unwrap();
        text(
            field(field(&verdict, "primaries").unwrap(), name).unwrap(),
            "status",
        )
        .unwrap()
        .to_owned()
    };
    assert_eq!(score(&batches, "parallel"), "eligible");
    let change = |batch: &mut archive::Evidence, value| {
        batch
            .networks
            .get_mut("tor")
            .unwrap()
            .pairs
            .get_mut("parallel")
            .unwrap()
            .fill([Some(100), value]);
    };
    change(&mut batches[0], Some(91));
    assert_eq!(score(&batches, "parallel"), "inconclusive");
    change(&mut batches[0], Some(90));
    for i in [1, 2] {
        change(&mut batches[i], Some(101));
        assert_eq!(score(&batches, "parallel"), "rejected");
        change(&mut batches[i], Some(99));
        assert_eq!(score(&batches, "parallel"), "eligible");
    }
    batches[0]
        .networks
        .get_mut("direct")
        .unwrap()
        .pairs
        .get_mut("parallel")
        .unwrap()[9][1] = None;
    assert_eq!(score(&batches, "parallel"), "inconclusive");
    assert_eq!(score(&batches, "batch"), "eligible");
    let incomplete = verdict::render(&Json::Null, &batches, Json::Null).unwrap();
    assert_eq!(
        text(field(&incomplete, "integration").unwrap(), "status").unwrap(),
        "inconclusive"
    );
}

#[test]
fn one_serial_violation_or_history_difference_overrides_retrieval_and_factor_wins() {
    let mut batches = [synthetic("full"), synthetic("locked"), synthetic("unseen")];
    let check = |batches: &[archive::Evidence]| {
        let report = verdict::render(&Json::Null, batches, Json::Null).unwrap();
        assert_eq!(
            text(field(&report, "integration").unwrap(), "status").unwrap(),
            "rejected"
        );
        let primaries = field(&report, "primaries").unwrap();
        assert_eq!(
            text(field(primaries, "chunker").unwrap(), "status").unwrap(),
            "eligible"
        );
        assert_eq!(
            text(field(primaries, "batch").unwrap(), "status").unwrap(),
            "rejected"
        );
    };
    batches[1].networks.get_mut("tor").unwrap().layouts[4].file_violations = 1;
    check(&batches);
    let network = batches[1].networks.get_mut("tor").unwrap();
    network.layouts[4].file_violations = 0;
    network.disqualified.insert(combined::ADAPTIVE.id());
    check(&batches);
}

#[test]
fn measured_serial_gap_and_listing_limits_are_per_target_and_not_waves() {
    let case = Case::Combined;
    let mut w = Workload::default();
    let catalog = w.add("catalog", Origin::Catalog(255)).unwrap();
    let full = w
        .add(
            "names-256",
            Origin::Change(catalog, Edit::Create("shelf", Source::Directory)),
        )
        .unwrap();
    let original = w
        .add(
            "original",
            Origin::Change(
                full,
                Edit::Create(combined::SCAN, Source::Binary(2 * WINDOW)),
            ),
        )
        .unwrap();
    let wide = w
        .add(
            "names-257",
            Origin::Change(original, Edit::Create("added", Source::Text("new", 1))),
        )
        .unwrap();
    w.add("undo-name", Origin::Change(wide, Edit::Remove("added")))
        .unwrap();
    w.schedule(case).unwrap();
    let inputs = w.json(case);
    let corpus = Corpus {
        fingerprint: hash(&inputs).unwrap(),
        inputs,
        controls: ready(combined::matrix(case, &w)).unwrap(),
        requests: w.requests,
    };
    let links =
        Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))
            .unwrap();
    let slot = Slot {
        trial: Trial::Files(case),
        profile: "direct",
        seed: 1000,
    };
    let raw = reads::adaptive(case, slot.seed, corpus, &links.only(slot.profile).unwrap())
        .unwrap()
        .json;
    let mut data = observe::Samples::default();
    data.record(Batch::Smoke, slot, &links, &raw).unwrap();
    assert_eq!(data.layouts[1].directory, 8);
    assert!(data.layouts[1].directory_violations >= 2);
    assert_eq!(data.layouts[4].directory, 0);
    assert_eq!(data.layouts[4].matched, data.layouts[0].matched);
    let diagnostics = data.diagnostics();
    let costs = field(&diagnostics, "cold_costs").unwrap();
    for (arm, calls) in [
        ("flat", 1),
        ("ordered-indexed", 3),
        ("adaptive-adaptive", 1),
    ] {
        let gap = field(costs, &format!("combined/{arm}/serial/gap")).unwrap();
        assert_eq!(
            number(field(gap, "totals").unwrap(), "network_calls").unwrap(),
            calls
        );
    }
}
