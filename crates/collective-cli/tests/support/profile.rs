//! Environment isolation shared by the real `collective` process tests.

use std::env;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const PROFILE: &str = "LLVM_PROFILE_FILE";

pub fn command(binary: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(binary);
    isolate(&mut command, env::var_os(PROFILE).map(PathBuf::from));
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn isolate(command: &mut Command, destination: Option<PathBuf>) {
    command.env_clear();
    if let Some(file) = destination
        && file.is_absolute()
        && file.ends_with("%m-%p.profraw")
    {
        command.env(PROFILE, file);
    }
}

// Only the parent writes expectations. A merged CLI hit alone cannot tell
// whether another child died or ran without instrumentation.
pub fn expect_profile(pid: u32) {
    if let Some(dir) = env::var_os("COLLECTIVE_DX_CHILDREN") {
        expect_profile_in(Path::new(&dir), pid);
    }
}

// Crash-recovery tests intentionally SIGKILL a live child before it can flush
// counters; clear its expected PID and record `killed-child` instead.
#[allow(dead_code)]
pub fn killed_child(pid: u32) {
    if let Some(dir) = env::var_os("COLLECTIVE_DX_CHILDREN") {
        killed_child_in(Path::new(&dir), pid);
    }
}

fn expect_profile_in(dir: &Path, pid: u32) {
    let name = format!("{}-{pid}", env!("CARGO_CRATE_NAME"));
    std::fs::File::create_new(dir.join(name)).expect("record coverage child");
}

fn killed_child_in(dir: &Path, pid: u32) {
    let name = format!("{}-{pid}", env!("CARGO_CRATE_NAME"));
    match std::fs::remove_file(dir.join(name)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("clear killed coverage child: {error}"),
    }
    std::fs::write(dir.join("killed-child"), []).expect("record killed coverage child");
}

#[test]
fn only_the_profile_destination_survives_environment_isolation() {
    let mut child = Command::new("collective");
    child.env("COLLECTIVE_BIN", "parent-only");
    let destination = env::temp_dir().join("run").join("%m-%p.profraw");
    isolate(&mut child, Some(destination.clone()));
    assert!(
        child
            .get_envs()
            .eq([(OsStr::new(PROFILE), Some(destination.as_os_str()))])
    );
    for invalid in [
        None,
        Some(PathBuf::from("relative/%m-%p.profraw")),
        Some(env::temp_dir().join("shared.profraw")),
    ] {
        isolate(&mut child, invalid);
        assert_eq!(child.get_envs().count(), 0);
    }
}

#[test]
fn killed_child_replaces_expected_profile_with_killed_marker() {
    let dir = env::temp_dir().join(format!(
        "collective-profile-{}-{}",
        env!("CARGO_CRATE_NAME"),
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();

    let expected = dir.join(format!("{}-42", env!("CARGO_CRATE_NAME")));
    expect_profile_in(&dir, 42);
    assert!(expected.exists());

    killed_child_in(&dir, 42);
    assert!(!expected.exists());
    assert!(dir.join("killed-child").exists());

    killed_child_in(&dir, 99);
    assert!(dir.join("killed-child").exists());

    std::fs::remove_dir_all(&dir).unwrap();
}
