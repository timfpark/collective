use std::env;
use std::fs;
use std::io;
use std::process::{self, Command};

const BIN: &str = env!("CARGO_BIN_EXE_collective");

#[test]
fn clean_install_runs_without_setup_and_removes_completely() {
    let home = env::temp_dir().join(format!("collective-cli-{}", process::id()));
    fs::create_dir(&home).expect("create empty home");
    let prefix = home.join("collective-preview");
    fs::create_dir(&prefix).unwrap();
    let executable = prefix.join(format!("collective{}", env::consts::EXE_SUFFIX));
    fs::copy(BIN, &executable).expect("install standalone executable");

    let run = |arg: &str| {
        let output = Command::new(&executable)
            .arg(arg)
            .env_clear()
            .env("HOME", &home)
            .env("USERPROFILE", &home)
            .current_dir(&home)
            .output()
            .expect("run installed collective");
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        String::from_utf8(output.stdout).unwrap()
    };
    let help = run("--help");
    assert!(help.contains("Usage: collective"));
    assert!(help.contains("DRAFT PUBLIC"));
    assert!(help.contains("loopback only"));
    assert_eq!(run("help"), help);
    assert_eq!(run("-h"), help);
    for arg in ["--version", "-V", "version"] {
        assert_eq!(
            run(arg),
            format!("collective {}\n", env!("CARGO_PKG_VERSION"))
        );
    }

    fs::remove_file(executable).unwrap();
    fs::remove_dir(prefix).expect("no other installation files");
    fs::remove_dir(home).expect("no local state created");
}

fn assert_rejected(args: &[&str], reason: &str) {
    let output = Command::new(BIN).args(args).env_clear().output().unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains(reason), "{error}");
    assert!(error.contains("collective --help"));
    assert!(!error.contains("not-for-display"));
}

#[test]
fn invalid_input_cannot_trigger_success_or_leak_into_diagnostics() {
    assert_rejected(&[], "Missing command");
    assert_rejected(&["--not-for-display"], "Unknown");
    assert_rejected(&["not-for-display", "--help"], "Unknown");
    assert_rejected(&["--help", "not-for-display"], "additional arguments");
    assert_rejected(&["--version", "--tor-only"], "additional arguments");
}

#[cfg(unix)]
#[test]
fn non_unicode_arguments_are_usage_errors_not_panics() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let output = Command::new(BIN)
        .arg(OsStr::from_bytes(b"not-for-display\xff"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(
        !String::from_utf8(output.stderr)
            .unwrap()
            .contains("not-for-display")
    );
}

#[test]
fn unavailable_commands_never_report_a_session_or_print_a_link() {
    for command in ["host", "status", "stop", "storage", "pin", "donation"] {
        assert_rejected(&[command], "Not available in draft preview");
    }
    assert_rejected(
        &["serve", "not-for-display"],
        "Not available in draft preview",
    );
    assert_rejected(
        &["join", "collective://envelope/not-for-display?net=tor"],
        "No connection attempted",
    );
}

#[test]
fn reader_commands_check_links_but_never_join_or_echo_input() {
    let root = collective_object::Cid::from_draft_sha256(b"town");
    let public = format!("collective://public/{root}?draft=1&name=town&peer=127.0.0.1:49152");
    assert_rejected(&["join", &public], "Not available in draft preview");
    assert_rejected(&["open", &public, "page"], "Not available in draft preview");
    for invalid in [
        format!("{public}&key=not-for-display"),
        format!("{public}&net=tor"),
        format!("collective://collection/{root}?name=not-for-display"),
        format!("collective://public/{root}:not-for-display"),
    ] {
        assert_rejected(&["join", &invalid], "Invalid link");
        assert_rejected(&["open", &invalid, "page"], "Invalid link");
    }
    assert_rejected(
        &["--tor-only", "join", &public],
        "Tor-only input unsupported",
    );
    assert_rejected(
        &["join", &public, "--tor-only"],
        "Tor-only input unsupported",
    );
    assert_rejected(
        &["open", "--tor-only", &public, "page"],
        "Tor-only input unsupported",
    );
}

#[test]
fn an_unknown_hash_is_unverifiable_not_a_malformed_link() {
    let output = Command::new(BIN)
        .args([
            "join",
            "collective://public/81820100?draft=1&name=not-for-display&peer=127.0.0.1:1",
        ])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(5));
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("Unsupported CID format"));
    assert!(error.contains("No connection attempted"));
    assert!(!error.contains("not-for-display"));
}

#[test]
fn failed_output_reports_the_destination_error() {
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let output = Command::new(BIN)
        .arg("--version")
        .stdout(writer)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("destination")
    );
}
