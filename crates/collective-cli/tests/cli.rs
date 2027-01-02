use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::process::{self, Command, Output};
use std::sync::{PoisonError, RwLock};

#[path = "support/profile.rs"]
mod profile;

const BIN: &str = env!("CARGO_BIN_EXE_collective");

// Hold the write lock while copying a freshly created executable or closing a
// test pipe's read end, and the read lock around every child spawn, so
// concurrent spawns cannot inherit a transient descriptor (triggering Linux
// `ETXTBSY` or keeping a broken-pipe test's read end alive before `CLOEXEC`).
static SPAWN_LOCK: RwLock<()> = RwLock::new(());

fn copy_executable(source: impl AsRef<Path>, destination: impl AsRef<Path>) -> io::Result<u64> {
    let _guard = SPAWN_LOCK.write().unwrap_or_else(PoisonError::into_inner);
    fs::copy(source, destination)
}

fn closed_pipe_writer() -> io::Result<io::PipeWriter> {
    let _guard = SPAWN_LOCK.write().unwrap_or_else(PoisonError::into_inner);
    let (reader, writer) = io::pipe()?;
    drop(reader);
    Ok(writer)
}

fn run_command(command: &mut Command) -> io::Result<Output> {
    let _guard = SPAWN_LOCK.read().unwrap_or_else(PoisonError::into_inner);
    let child = command.spawn()?;
    profile::expect_profile(child.id());
    child.wait_with_output()
}

#[test]
fn clean_install_runs_without_setup_and_removes_completely() {
    let home = env::temp_dir().join(format!("collective-cli-{}", process::id()));
    fs::create_dir(&home).expect("create empty home");
    let prefix = home.join("collective-preview");
    fs::create_dir(&prefix).unwrap();
    let executable = prefix.join(format!("collective{}", env::consts::EXE_SUFFIX));
    copy_executable(BIN, &executable).expect("install standalone executable");

    let run = |arg: &str| {
        let output = run_command(
            profile::command(&executable)
                .arg(arg)
                .env("HOME", &home)
                .env("USERPROFILE", &home)
                // Make session lookup and direct peer access unavailable.
                .env("COLLECTIVE_CONTROL_DIR", &executable)
                .env("COLLECTIVE_TOR_ONLY", "1")
                .current_dir(&home),
        )
        .expect("run installed collective");
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        String::from_utf8(output.stdout).unwrap()
    };
    let help = run("--help");
    assert_eq!(run("help"), help);
    assert_eq!(run("-h"), help);

    let text = help.replace('\n', " ");
    for expected in [
        "Usage: collective",
        "DRAFT PUBLIC",
        "Direct (loopback only; not anonymous)",
        "Only your account controls",
        "foreground host",
        "At [/] reader>, type 'help'",
        "join --as <alias> <public-link>",
        "rename <old> <new>",
        "List joined names without contacting peers",
        "--verbose",
        "ls <alias[/path]>",
        "open <public-link> <path>",
        "open <alias>/<path>",
        "leave <alias>",
        "share [--as <name>] <directory>",
        "List active shares, not joined readers",
        "link [--share] <name>",
        "unshare [name]",
        "serve for share",
        "unserve for unshare",
        "anyone on this machine",
        "stop --recover-stale",
        "create [--exclude <relative-path>]",
        "Register this folder, without saving files",
        "storage init",
        "storage status",
        "storage rotate",
        "storage retire",
        "storage backup <archive> --key-fd <fd>",
        "storage restore <archive> --key-fd <fd> --store-dir",
        "storage reconcile",
        "without prompting",
        "frozen public snapshot",
        "nothing and donates 0 B",
        "Edit originals, not snapshots",
        "No commits, publishing, durable backup",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in {help}");
    }
    assert!(!text.contains("DARWIN_USER_TEMP_DIR"));
    let detailed = run_command(
        profile::command(&executable)
            .args(["--help", "--verbose"])
            .env("COLLECTIVE_CONTROL_DIR", &executable)
            .env("COLLECTIVE_TOR_ONLY", "1")
            .current_dir(&home),
    )
    .unwrap();
    assert!(detailed.status.success());
    assert_eq!(detailed.stdout, help.as_bytes());
    let details = String::from_utf8(detailed.stderr)
        .unwrap()
        .replace('\n', " ");
    for expected in [
        "collective stop --recover-stale",
        "/run/user/<euid>/collective",
        "/tmp/collective-<euid>",
        "DARWIN_USER_TEMP_DIR",
        "'collective unshare town', then 'collective share ./town'",
        "send the new link",
        "Old links do not follow changes",
        "not a commit and saves no past versions",
        "First use asks separately about protected storage",
        "These exclusions are fixed",
    ] {
        assert!(
            details.contains(expected),
            "missing {expected:?} in {details}"
        );
    }

    let supported = [
        "help", "version", "host", "join", "rename", "ls", "open", "leave", "share", "unshare",
        "serve", "unserve", "shares", "link", "status", "stop", "storage", "create",
    ];
    for entry in help.lines().filter_map(|line| line.strip_prefix("  ")) {
        let verb = entry.split([' ', ',']).next().unwrap();
        assert!(supported.contains(&verb), "unexpected command: {entry}");
    }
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
    let output = run_command(
        profile::command(BIN)
            .env("COLLECTIVE_CONTROL_DIR", BIN)
            .args(args),
    )
    .unwrap();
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
    assert_rejected(
        &["--help", "--verbose", "not-for-display"],
        "additional arguments",
    );
    assert_rejected(&["--verbose", "help", "--verbose"], "only once");
    assert_rejected(&["--version", "--tor-only"], "additional arguments");
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    for command in ["host", "status", "stop", "shares"] {
        assert_rejected(&[command, "not-for-display"], "additional arguments");
        assert_rejected(&[command, "--tor-only"], "additional arguments");
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    for args in [
        &["leave"][..],
        &["leave", "not-for-display/page"],
        &["leave", "not-for-display", "another"],
    ] {
        assert_rejected(args, "leave <alias>");
    }
}

#[cfg(unix)]
#[test]
fn non_unicode_arguments_are_usage_errors_not_panics() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let output =
        run_command(profile::command(BIN).arg(OsStr::from_bytes(b"not-for-display\xff"))).unwrap();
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
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    for command in [
        "host", "ls", "status", "stop", "share", "unshare", "serve", "unserve", "shares", "link",
        "storage", "create",
    ] {
        assert_rejected(&[command], "Not available in draft preview");
    }
    for command in ["pin", "donation"] {
        assert_rejected(&[command], "Not available in draft preview");
    }
    assert_rejected(
        &["join", "collective://envelope/not-for-display?net=tor"],
        "No connection attempted",
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn create_accepts_only_fixed_relative_exclusions_and_account_locations() {
    for path in [
        "",
        "/not-for-display",
        ".",
        "..",
        "a/../b",
        "a//b",
        "a/",
        "a\\b",
        "*.txt",
        "NUL",
        "not-for-display\x1b",
    ] {
        assert_rejected(&["create", "--exclude", path], "collective create");
    }
    for (first, second) in [
        ("draft", "draft"),
        ("draft", "draft/page"),
        ("draft/page", "draft"),
        ("draft/a", "Draft/b"),
    ] {
        assert_rejected(
            &["create", "--exclude", first, "--exclude", second],
            "collective create",
        );
    }
    for options in [
        &["not-for-display"][..],
        &["--yes"],
        &["--exclude"],
        &["--exclude", "--non-interactive"],
        &["--store-dir", "not-for-display"],
        &["--store-dir", "/a/../b"],
        &["--store-dir", "/a", "--store-dir", "/b"],
        &["--enrollment-file", "not-for-display"],
        &["--non-interactive", "--non-interactive"],
        &["--from", "reader"],
        &["--logical-limit", "1GiB"],
        &["--disk-limit", "6GiB"],
        &["--keepassxc-bin", "/usr/bin/keepassxc"],
        &[
            "--secret-collection-path",
            "/org/freedesktop/secrets/collection/c1",
        ],
        &["--secret-collection-label", "Local"],
        &["--session-bus", "unix:path=/run/user/1/bus"],
    ] {
        assert_rejected(&[&["create"], options].concat(), "collective create");
    }
    #[cfg(target_os = "macos")]
    assert_rejected(
        &["create", "--enrollment-file", "/config/file"],
        "collective create",
    );
    assert_rejected(&["storage", "create"], "storage init");
    assert_rejected(&["storage", "init", "--exclude", "file"], "storage init");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn create_refuses_without_a_calling_terminal_before_any_discovery_or_writes() {
    use std::io::Write;

    let folder = env::temp_dir().join(format!("collective-create-{}", process::id()));
    fs::create_dir(&folder).unwrap();
    for flags in [&[][..], &["--non-interactive"], &["--verbose"]] {
        let mut command = profile::command(BIN);
        command
            .current_dir(&folder)
            .env("COLLECTIVE_CONTROL_DIR", BIN)
            .args([
                "create",
                "--exclude",
                "tmp",
                "--exclude",
                "tmp.txt",
                "--store-dir",
            ])
            .arg(folder.join("not-for-display"))
            .args(flags);
        #[cfg(target_os = "linux")]
        command
            .arg("--enrollment-file")
            .arg(folder.join("settings"));
        if flags.is_empty() {
            command.stdin(process::Stdio::null());
        } else {
            let (input, mut answers) = io::pipe().unwrap();
            answers.write_all(b"yes\nyes\nyes\n").unwrap();
            drop(answers);
            command.stdin(input);
        }
        let output = run_command(&mut command).unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("terminal") && !error.contains("not-for-display"));
        assert!(!error.contains("[y/N]"));
    }
    fs::remove_dir(folder).expect("nothing written");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn recovery_requires_explicit_private_input_and_cannot_be_approved_by_a_pipe() {
    for args in [
        &["storage", "backup", "not-for-display"][..],
        &["storage", "backup", "archive", "--key-fd", "0"],
        &["storage", "backup", "archive", "--key-fd", "2"],
        &[
            "storage",
            "backup",
            "archive",
            "--key-fd",
            "not-for-display",
        ],
        &[
            "storage", "backup", "archive", "--key-fd", "3", "--key-fd", "4",
        ],
        &["storage", "restore", "archive", "--key-fd", "3"],
        &[
            "storage",
            "restore",
            "archive",
            "--store-dir",
            "/new",
            "--key-fd",
            "3",
            "--non-interactive",
        ],
        &["storage", "reconcile", "--yes"],
        &["storage", "reconcile", "--non-interactive"],
    ] {
        assert_rejected(args, "storage backup");
    }
    for args in [
        &[
            "storage",
            "restore",
            "archive",
            "--key-fd",
            "3",
            "--store-dir",
            "/not-for-display",
        ][..],
        &["storage", "reconcile"],
    ] {
        let output = run_command(
            profile::command(BIN)
                .args(args)
                .stdin(std::process::Stdio::null()),
        )
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("terminal") && !error.contains("not-for-display"));
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn changes_refuse_piped_consent_and_setup_options_before_discovery() {
    for action in ["rotate", "retire"] {
        assert_rejected(&["storage", action, "--yes"], "storage rotate");
        assert_rejected(
            &["storage", action, "--disk-limit", "1GiB"],
            "storage retire",
        );
        for flags in [&[][..], &["--non-interactive"]] {
            let output = run_command(
                profile::command(BIN)
                    .args(["storage", action, "--store-dir", "/not-for-display"])
                    .args(flags)
                    .env("COLLECTIVE_CONTROL_DIR", BIN)
                    .stdin(std::process::Stdio::null()),
            )
            .unwrap();
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            let error = String::from_utf8(output.stderr).unwrap();
            assert!(
                error.contains("confirmation in a terminal") && !error.contains("not-for-display")
            );
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn setup_rejects_invalid_options_and_requires_a_terminal_before_discovery() {
    for args in [
        &["storage"][..],
        &["storage", "init", "--yes"],
        &["storage", "init", "--password", "not-for-display"],
        &["storage", "status", "--logical-limit", "1GiB"],
        &["storage", "status", "--store-dir", "not-for-display"],
        &["storage", "status", "--store-dir", "/a/../not-for-display"],
        &[
            "storage",
            "init",
            "--disk-limit",
            "1GiB",
            "--disk-limit",
            "2GiB",
        ],
    ] {
        assert_rejected(args, "storage init");
    }
    for size in ["0", "-1", "1.5GiB", "8MB", "18446744073709551615GiB"] {
        assert_rejected(&["storage", "init", "--logical-limit", size], "whole bytes");
    }
    for flags in [&[][..], &["--non-interactive"], &["--verbose"]] {
        let output = run_command(
            profile::command(BIN)
                .args(["storage", "init", "--store-dir", "/not-for-display"])
                .args(flags)
                .env("COLLECTIVE_CONTROL_DIR", BIN)
                .stdin(std::process::Stdio::null()),
        )
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"Run collective storage init in a terminal first.\n"
        );
    }
}

#[cfg(all(debug_assertions, any(target_os = "linux", target_os = "macos")))]
#[test]
fn unsafe_control_overrides_fail_instead_of_reporting_account_status() {
    for invalid in ["", "relative", BIN] {
        for args in [&["status"][..], &["status", "--verbose"]] {
            let output = run_command(
                profile::command(BIN)
                    .env("COLLECTIVE_CONTROL_DIR", invalid)
                    .args(args),
            )
            .unwrap();
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            assert!(output.stdout.is_empty());
            let error = String::from_utf8(output.stderr).unwrap();
            assert!(error.starts_with("UNKNOWN: check the owning terminal"));
            assert!(!error.contains("Stopped") && !error.contains("Sharing nothing"));
            assert_eq!(error.contains("No automatic retry"), args.len() == 2);
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn ls_rejects_extra_or_unsafe_targets_before_session_lookup() {
    assert_rejected(&["ls", "town", "not-for-display"], "ls <alias[/path]>");
    for path in [
        "/town",
        "town/",
        "town/./a",
        "town/CON.txt",
        "town/a\\b",
        "town/\x1bnot-for-display",
        "collective://public/not-for-display",
    ] {
        assert_rejected(&["ls", path], "unsafe path");
    }
    assert_rejected(&["ls", "town", "--tor-only"], "Tor-only input unsupported");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn local_names_are_single_safe_aliases_checked_before_owner_lookup() {
    let root = collective_object::Cid::from_draft_sha256(b"blog");
    let link = format!("collective://public/{root}?draft=1&name=blog&peer=127.0.0.1:1");
    for name in [
        "",
        "-option",
        "not-for-display/page",
        "blog:page",
        "two words",
        "cOn",
        &"a".repeat(33),
    ] {
        assert_rejected(&["join", "--as", name, &link], "Invalid reader alias");
        assert_rejected(&["rename", name, "blog"], "Invalid reader alias");
        assert_rejected(&["rename", "blog", name], "Invalid reader alias");
    }
    for args in [
        &["join", "--as"][..],
        &["join", "--as", "blog"],
        &["join", &link, "--as", "blog"],
        &["join", "--as", "blog", &link, "not-for-display"],
    ] {
        assert_rejected(args, "join [--as <alias>]");
    }
    for args in [
        &["rename"][..],
        &["rename", "blog"],
        &["rename", "blog", "other", "not-for-display"],
    ] {
        assert_rejected(args, "rename <old> <new>");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn both_share_spellings_require_one_local_directory_before_session_setup() {
    for command in ["share", "serve"] {
        for args in [
            &[command][..],
            &[command, ""],
            &[command, "--not-for-display"],
            &[command, "not-for-display", "another"],
            &[command, "--edition", "1"],
            &[command, "--publication", "1"],
            &[command, "--as", "town"],
            &[command, "--as", "CON", "not-for-display"],
            &[command, "--as", "a/b", "not-for-display"],
            &[command, "--as", "a", "--as", "b", "not-for-display"],
            &[
                command,
                "--as",
                "town",
                "collective://public/not-for-display",
            ],
            &[command, "collective://envelope/not-for-display?net=tor"],
            &[command, "collective://collection/not-for-display"],
            &[command, "not-for-display.collective-grant"],
            &[command, "not-for-display.collective-bundle"],
        ] {
            assert_rejected(args, &format!("{command} [--as <name>] <directory>"));
        }
        assert_rejected(&[command, "--tor-only", "not-for-display"], "Tor-only");
        assert_rejected(&[command, "not-for-display", "--tor-only"], "Tor-only");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn share_controls_reject_unsafe_or_unsupported_targets_before_lookup() {
    for command in ["link", "unshare", "unserve"] {
        for args in [
            &[command, ""][..],
            &[command, "collective://envelope/not-for-display"],
            &[command, "_not-for-display"],
            &[command, "CoM1"],
            &[command, "not-for-display", "another"],
            &[command, "012345678901234567890123456789012"],
        ] {
            assert_rejected(args, "collective ");
        }
        assert_rejected(&[command, "not-for-display", "--tor-only"], "Tor-only");
    }
    for args in [
        &["link"][..],
        &["link", "--share"],
        &["link", "--share", "--share", "not-for-display"],
        &["link", "--snapshot", "not-for-display"],
        &["link", "--collection", "not-for-display"],
    ] {
        assert_rejected(args, "link [--share] <name>");
    }
    assert_rejected(
        &["link", "--publication", "not-for-display"],
        "Publication citations",
    );
}

#[test]
fn reader_commands_reject_unsafe_links_without_echoing_input() {
    let root = collective_object::Cid::from_draft_sha256(b"town");
    let public = format!("collective://public/{root}?draft=1&name=town&peer=127.0.0.1:49152");
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    assert_rejected(&["join", &public], "Not available in draft preview");
    assert_rejected(&["join"], "No connection attempted");
    assert_rejected(&["open", &public, "--verbose"], "No connection attempted");
    assert_rejected(&["open", "--verbose", &public, "--verbose"], "only once");
    assert_rejected(
        &["join", &public, "not-for-display"],
        "No connection attempted",
    );
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    assert_rejected(&["open", &public, "page"], "Not available in draft preview");
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    for path in [
        "",
        "/page",
        "a//b",
        "a/../b",
        "a/%2E",
        "C:page",
        "not-for-display/",
    ] {
        assert_rejected(&["open", &public, path], "No connection attempted");
        assert_rejected(
            &["open", &format!("town/{path}")],
            "No connection attempted",
        );
    }
    assert_rejected(
        &["open", &public, "page", "extra"],
        "No connection attempted",
    );
    for invalid in [
        format!("{public}&key=not-for-display"),
        format!("{public}&net=tor"),
        format!("collective://collection/{root}?name=not-for-display"),
        format!("collective://public/{root}:not-for-display"),
    ] {
        assert_rejected(&["join", &invalid], "Invalid link");
        assert_rejected(&["join", "--verbose", &invalid], "Invalid link");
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
    assert_rejected(
        &["open", &public, "--tor-only"],
        "Tor-only input unsupported",
    );
}

#[test]
fn an_unknown_hash_is_unverifiable_not_a_malformed_link() {
    let output = run_command(profile::command(BIN).args([
        "join",
        "collective://public/81820100?draft=1&name=not-for-display&peer=127.0.0.1:1",
    ]))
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
    let writer = closed_pipe_writer().unwrap();
    let output = run_command(profile::command(BIN).arg("--version").stdout(writer)).unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("destination")
    );
}
