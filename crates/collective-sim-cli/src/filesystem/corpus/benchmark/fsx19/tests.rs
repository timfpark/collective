use std::path::Path;

use super::*;
use crate::cli::parse_cli_args;
use crate::filesystem::corpus::{Case, Workload, ready};

#[test]
fn only_the_combined_five_repeat_plan_can_measure() {
    let args = [
        "filesystem-benchmark",
        "--hardware=test",
        "--rustc=test",
        "--layout=adaptive",
    ];
    for mode in ["--fsx-19=dry-run", "--fsx-19=measure"] {
        let parse = |case, repeats| parse_cli_args(args.into_iter().chain([case, repeats, mode]));
        assert!(parse("--case=combined", "--repeats=5").is_ok());
        assert!(parse("--case=quick", "--repeats=5").is_err());
        assert!(parse("--case=combined", "--repeats=3").is_err());
    }
    assert!(
        parse_cli_args(args.into_iter().chain([
            "--case=combined",
            "--fsx-19=dry-run",
            "--output=ignored"
        ]))
        .is_err()
    );
}

#[test]
fn reject_drift_even_when_the_history_claims_success() {
    let profiles = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles");
    check_inputs(&Links::from_dir(&profiles).unwrap()).unwrap();
    assert!(check_fixture("other-draw").is_err());
    let control = object([
        ("policy", Json::string(Profile::Flat.id())),
        ("history_independent", Json::Bool(true)),
        ("comparisons", Json::Array(vec![])),
    ]);
    let reference = Reference::for_layout("flat").unwrap();
    assert!(
        reference
            .verify(Profile::Flat, &control, reference.control)
            .is_err()
    );
    assert!(
        reference
            .verify(combined::ADAPTIVE, &control, reference.control)
            .is_err()
    );
}

#[test]
fn refuse_low_headroom_and_charge_the_warmup_and_page_padding_before_io() {
    let mut available = resources::Resources {
        memory: 2 << 30,
        free: 4 << 30,
        page: 4096,
        filesystem: "test",
    };
    assert!(available.check().is_ok());
    available.memory = 128 << 20;
    assert!(available.check().is_err());
    available.memory = 2 << 30;
    available.free = 1024;
    assert!(available.check().is_err());

    let budget = |shapes: &[Vec<usize>]| {
        resources::budget(123, shapes, [[1, 4096].as_slice()].into_iter(), 4096)
    };
    assert_eq!(budget(&[vec![10, 20]]).unwrap(), 123 + 6 * (30 + 8192));
    assert!(budget(&[vec![1, usize::MAX]]).is_err());
    assert!(budget(&[vec![11 << 20]]).is_err());
    assert!(budget(&vec![vec![10 << 20]; 12]).is_err());
}

#[test]
#[ignore = "opt-in FSX-18 combined controls; no disk or network"]
fn combined_controls_match_the_fsx18_reference() {
    let w = Workload::generate(Case::Combined).unwrap();
    check_fixture(&hash(&w.json(Case::Combined)).unwrap()).unwrap();
    for layout in ["flat", "ordered", "adaptive"] {
        let reference = Reference::for_layout(layout).unwrap();
        let control = ready(combined::replayed(Case::Combined, reference.profile, &w)).unwrap();
        assert!(control.report.passed);
        let report = &control.report.json;
        reference
            .verify(reference.profile, report, &hash(report).unwrap())
            .unwrap();
        for (i, kind) in ORIGINAL {
            let r = &w.requests[i];
            assert_eq!(w.checkpoints[r.target].id, "original");
            assert_eq!(r.kind(), kind);
            if kind == "sequential_read" {
                let graph = control.graphs[r.target].as_ref().unwrap();
                assert_eq!(
                    r.planned_lookups(graph).unwrap().len(),
                    reference.sequential_lookups
                );
            }
        }
    }
}
