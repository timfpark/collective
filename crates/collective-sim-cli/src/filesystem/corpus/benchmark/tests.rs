use super::super::{Edit, Origin, SCAN, Source};
use super::*;
use crate::cli::parse_cli_args;

#[test]
fn only_bounded_public_cases_and_matching_layouts_can_run() {
    let args = [
        "filesystem-benchmark",
        "--hardware=test host",
        "--rustc=test",
        "--case=sizes",
        "--layout=fastcdc-gear-256",
    ];
    assert!(matches!(
        parse_cli_args(args),
        Ok(CliCommand::FilesystemBenchmark(_))
    ));
    for flag in [
        "--case=edits",
        "--layout=prefix",
        "--repeats=2",
        "--repeats=10",
        "--input=personal",
        "--seeds=1000",
        "--peer=127.0.0.1",
    ] {
        assert!(
            parse_cli_args(args.into_iter().chain([flag])).is_err(),
            "{flag}"
        );
    }
    assert!(parse_cli_args([&args[..4], &["--layout=ordered"]].concat()).is_err());
    assert!(parse_cli_args(args.into_iter().take(3)).is_err());
}

#[test]
fn a_failed_simulation_history_withholds_all_costs() {
    let mut w = Workload::default();
    let base = w
        .add(
            "original",
            Origin::Import(vec![(SCAN, Source::Fill(1, 4096))]),
        )
        .unwrap();
    let changed = w
        .add(
            "grown",
            Origin::Change(
                base,
                Edit::Splice {
                    path: SCAN,
                    offset: 4096,
                    remove: 0,
                    insert: "p",
                    copies: 1,
                },
            ),
        )
        .unwrap();
    w.schedule(Case::Sizes).unwrap();
    w.checkpoints[changed].same_as = Some(base);
    let Candidate::File(profile) = Candidate::select(Case::Sizes, "fixed-1024").unwrap() else {
        panic!("missing sizing policy")
    };
    let mut proxies = disk::Proxies::default();
    let err = files::run(&w, profile, 3, &mut proxies, None).unwrap_err();
    assert!(err.to_string().contains("comparison-only, ineligible"));
    assert_eq!(proxies.run(3).unwrap(), Json::Array(vec![]));
}

#[test]
fn proxy_shapes_distinguish_order_and_reject_excess_before_allocating_buffers() {
    let mut proxies = disk::Proxies::default();
    let first = proxies.register(vec![4096, 128]).unwrap();
    assert_eq!(first, proxies.register(vec![4096, 128]).unwrap());
    assert_ne!(first, proxies.register(vec![128, 4096]).unwrap());
    assert!(proxies.register(vec![0]).is_err());
    let mut too_large = disk::Proxies::default();
    too_large.register(vec![1, usize::MAX]).unwrap();
    assert!(too_large.run(3).is_err());
}

#[test]
fn interrupted_report_persistence_leaves_no_orphaned_temp_files() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("report.json");
    let calls = std::cell::Cell::new(0u8);
    let err = persist_report_with(&target, "{\"ok\":true}", || {
        let n = calls.get();
        calls.set(n + 1);
        if n == 1 {
            Err("benchmark interrupted by signal".into())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert!(err.to_string().contains("interrupted"));
    assert!(!target.exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

    // Clean run persists the file and refuses to overwrite it on repeat.
    persist_report_with(&target, "{\"ok\":true}", || Ok(())).unwrap();
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "{\"ok\":true}");
    assert!(persist_report_with(&target, "{\"ok\":false}", || Ok(())).is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}
