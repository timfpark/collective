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
        let name = format!("{}-{pid}", env!("CARGO_CRATE_NAME"));
        std::fs::File::create_new(Path::new(&dir).join(name)).expect("record coverage child");
    }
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
