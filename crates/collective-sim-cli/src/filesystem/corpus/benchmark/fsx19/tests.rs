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
        memory: 1024 << 20,
        free: 1024 << 20,
        page: 4096,
        filesystem: "test",
    };
    assert!(available.check().is_ok());
    available.memory = (1024 << 20) - 1;
    assert!(available.check().is_err());
    available.memory = 2 << 30;
    available.free = (1024 << 20) - 1;
    assert!(available.check().is_err());

    // Cold budget charges page alignment per access slot: 1 + 1 -> 2 * 4096 = 8192.
    let budget = |shapes: &[Vec<usize>]| {
        resources::budget(123, shapes, [[1, 1].as_slice()].into_iter(), 4096)
    };
    assert_eq!(budget(&[vec![10, 20]]).unwrap(), 123 + 6 * (30 + 8192));
    assert!(budget(&[vec![1, usize::MAX]]).is_err());
    assert!(budget(&[vec![13 << 20]]).is_err());
    assert!(budget(&vec![vec![12 << 20]; 10]).is_err());
}

#[test]
fn platform_resource_parsers_handle_valid_and_malformed_inputs() {
    let vm_stat = "\
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               10000.
Pages active:                             20000.
Pages inactive:                           30000.
";
    assert_eq!(
        resources::parse_vm_stat(vm_stat, 16384),
        Some(40_000 * 16_384)
    );
    assert_eq!(resources::parse_vm_stat("Pages free: 10.\n", 4096), None);
    assert_eq!(
        resources::parse_vm_stat("Pages free: bad.\nPages inactive: 1.\n", 4096),
        None
    );

    let mountinfo = "\
24 1 179:2 / / rw,noatime shared:1 - ext4 /dev/mmcblk0p2 rw
30 24 0:31 / /tmp rw,nosuid - tmpfs tmpfs rw
31 24 0:32 / /var/fake - ext4 - overlay overlay rw
";
    assert!(resources::parse_linux_ext4_mount(mountinfo, "179:2"));
    assert!(!resources::parse_linux_ext4_mount(mountinfo, "0:31"));
    assert!(!resources::parse_linux_ext4_mount(mountinfo, "0:32"));
    assert!(!resources::parse_linux_ext4_mount(mountinfo, "8:1"));

    let meminfo =
        "MemTotal:        2048000 kB\nMemFree:          500000 kB\nMemAvailable:    1310720 kB\n";
    assert_eq!(
        resources::parse_linux_mem_available(meminfo),
        Some(1_310_720 * 1024)
    );
    assert_eq!(
        resources::parse_linux_mem_available("MemFree: 500 kB\n"),
        None
    );
    assert_eq!(
        resources::parse_linux_mem_available("MemAvailable: 500 MB\n"),
        None
    );
}

#[cfg(any(
    all(target_os = "macos", target_pointer_width = "64"),
    all(
        target_os = "linux",
        any(target_pointer_width = "32", target_pointer_width = "64")
    )
))]
#[test]
fn inspect_rejects_unprivate_tmpdir_and_output_outside_tmpdir() {
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;

    assert!(resources::inspect_in(Path::new("relative/tmp"), None).is_err());

    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("not-a-dir");
    std::fs::write(&file_path, b"x").unwrap();
    assert!(resources::inspect_in(&file_path, None).is_err());

    let shared = dir.path().join("shared");
    std::fs::create_dir(&shared).unwrap();
    std::fs::set_permissions(&shared, Permissions::from_mode(0o755)).unwrap();
    assert!(resources::inspect_in(&shared, None).is_err());

    let private = dir.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, Permissions::from_mode(0o700)).unwrap();

    // Reject outputs outside private TMPDIR, in nested subdirs, or clobbering existing files.
    assert!(resources::inspect_in(&private, Some(&dir.path().join("escape.json"))).is_err());
    assert!(resources::inspect_in(&private, Some(&private.join("nested/report.json"))).is_err());
    let existing = private.join("exists.json");
    std::fs::write(&existing, b"{}").unwrap();
    assert!(resources::inspect_in(&private, Some(&existing)).is_err());

    #[cfg(target_os = "macos")]
    {
        let fresh = private.join("fresh.json");
        let res = resources::inspect_in(&private, Some(&fresh)).unwrap();
        assert_eq!(res.filesystem, "apfs");
        assert!(res.page.is_power_of_two() && (4096..=65536).contains(&res.page));
        assert!(res.memory > 0);
        assert!(res.free > 0);
    }
}

#[test]
fn combined_fixture_and_original_targets_match_fsx18_pins() {
    let w = Workload::generate(Case::Combined).unwrap();
    check_fixture(&hash(&w.json(Case::Combined)).unwrap()).unwrap();
    let original = w
        .checkpoints
        .iter()
        .find(|c| c.id == "original")
        .expect("missing original checkpoint");
    for (i, kind) in ORIGINAL {
        let r = &w.requests[i];
        assert_eq!(w.checkpoints[r.target].id, "original");
        assert_eq!(r.kind(), kind);
    }
    for layout in ["flat", "ordered", "adaptive"] {
        let reference = Reference::for_layout(layout).unwrap();
        assert_eq!(reference.control.len(), 64);
        assert_eq!(reference.history.len(), 64);
        let edition = combined::Edition::import(reference.profile, &original.image, false).unwrap();
        assert_eq!(
            w.requests[98]
                .planned_lookups(&edition.graph)
                .unwrap()
                .len(),
            reference.sequential_lookups
        );
    }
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
