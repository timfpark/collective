#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use serde_json::Value;

fn trial(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_collective-storage-trial"));
    cmd.env("TMPDIR", root);
    cmd
}

#[cfg(target_os = "linux")]
fn unsupported(root: &Path) -> bool {
    use nix::sys::statfs;
    !matches!(
        statfs::statfs(root).unwrap().filesystem_type(),
        statfs::EXT4_SUPER_MAGIC
    )
}

#[cfg(target_os = "macos")]
fn unsupported(_: &Path) -> bool {
    false
}

#[test]
fn one_scheduled_block_emits_six_observations_and_no_verdict_or_leftovers() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let args = ["run", "7", "blog", "1", "import", "warm"];
    let output = trial(root).args(args).output().unwrap();
    assert_eq!(root.read_dir().unwrap().count(), 0);
    if unsupported(root) {
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("private, local ext4 or APFS"));
        return;
    }
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["record_kind"], "non_simulated_report");
    assert_eq!(report["analysis"]["verdict"]["reason"], "missing_evidence");
    assert_eq!(report["analysis"]["failure_count"], 0);
    let build = &report["evidence"]["build"];
    let command = build["commands"][0].as_array().unwrap();
    assert_eq!(command[1..], args);
    assert_eq!(build["redb_version"][0], 2);
    assert!(build["sqlite_version"][0].as_u64().unwrap() > 0);
    assert!(build["libsodium_version"][0].as_u64().unwrap() > 0);
    let machine = &report["evidence"]["machines"][0];
    assert_eq!(machine["host"]["machine"], 7);
    assert!(machine["host"]["starting_free_bytes"].as_u64().unwrap() > 0);
    let series = machine["series"].as_array().unwrap();
    assert_eq!(series.len(), 3);
    for s in series {
        let pair = &s["pairs"][0];
        assert_eq!(pair["input_sha256"], series[0]["pairs"][0]["input_sha256"]);
        for arm in ["protected", "diagnostic_control"] {
            let sample = &pair[arm]["measurement"];
            assert!(sample["timings"]["restart_ns"].as_u64().unwrap() > 0);
            assert!(sample["engine"]["sync_count"].as_u64().unwrap() > 0);
        }
    }
}

#[test]
fn bounded_safety_run_exercises_each_layout_without_claiming_full_evidence() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let output = trial(root)
        .args(["safety", "7", "--self-test"])
        .output()
        .unwrap();
    assert_eq!(root.read_dir().unwrap().count(), 0);
    if unsupported(root) {
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("private, local ext4 or APFS"));
        return;
    }
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["record_kind"], "non_simulated_report");
    assert_eq!(report["analysis"]["verdict"]["reason"], "missing_evidence");
    let machine = &report["evidence"]["machines"][0];
    let safety = machine["safety"].as_array().unwrap();
    assert_eq!(safety.len(), 3);
    for (s, candidate) in safety.iter().zip(["sqlite", "redb", "files"]) {
        assert_eq!(s["candidate"], candidate);
        assert_eq!(s["complete"], false);
        let trials = &s["trials"];
        let checks = &trials["checks"];
        assert_eq!(
            s["failures"],
            serde_json::json!([]),
            "{candidate}: {checks}"
        );
        assert_eq!(trials["hardware_power_loss_tested"], false);
        for name in [
            "flush_cuts",
            "recovery_cuts",
            "process_kill",
            "contention",
            "rollback",
            "sync_error",
            "directory_sync_error",
            "cold_images",
            "independent_stores",
        ] {
            assert!(
                checks[name]["cases"].as_u64().unwrap() > 0,
                "{candidate}: {name}"
            );
        }
        assert_eq!(checks["reservations"]["cases"], 7);
        assert!(checks["corrupt_records"]["cases"].as_u64().unwrap() >= 20);
        assert!(checks["key_access"]["cases"].as_u64().unwrap() >= 2);
        if candidate != "sqlite" {
            for name in [
                "short_write",
                "torn_write",
                "lost_write",
                "reordered_writes",
                "full_disk",
            ] {
                assert!(checks[name]["cases"].as_u64().unwrap() > 0);
            }
        }
        if candidate != "redb" {
            assert!(trials["boundary"].as_str().unwrap().contains("vfs_proxy"));
            assert!(checks["wal_frames"]["cases"].as_u64().unwrap() > 1);
            assert!(checks["checkpoint_pages"]["cases"].as_u64().unwrap() > 0);
            assert_eq!(checks["file_size_limit"]["cases"], 1);
        }
    }
    assert!(output.status.success());
    let json = std::str::from_utf8(&output.stdout).unwrap();
    for private in [
        root.to_str().unwrap(),
        "trial-folder",
        "trial correction note",
        "__safety",
    ] {
        assert!(!json.contains(private));
    }
}

#[test]
fn interrupting_a_worker_run_leaves_no_trial_directories() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    if unsupported(root) {
        return;
    }
    let mut supervisor = trial(root)
        .args(["run", "7", "blog", "5", "import", "warm"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(15) && supervisor.try_wait().unwrap().is_none() {
        if root
            .read_dir()
            .unwrap()
            .any(|entry| entry.unwrap().path().join("sample/lock").exists())
        {
            let pid = Pid::from_raw(supervisor.id().try_into().unwrap()).unwrap();
            kill_process(pid, Signal::TERM).unwrap();
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let output = supervisor.wait_with_output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("interrupted"));
    assert_eq!(root.read_dir().unwrap().count(), 0);
}
