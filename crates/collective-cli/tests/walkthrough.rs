//! The ADR 0019 visitor uses only the installed executable and one public link.
//! Match the binary's override guard: never exercise the real account registry.
#![cfg(all(debug_assertions, any(target_os = "linux", target_os = "macos")))]

#[path = "support/crash.rs"]
mod crash;
#[path = "../src/control/endpoint/lease.rs"]
mod lease;
#[path = "walkthrough/peer.rs"]
mod peer;
#[path = "support/profile.rs"]
mod profile;
#[path = "walkthrough/task/mod.rs"]
mod task;

use std::fs;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{self, Child};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{Cid, FormatPolicy, ObjectRef};
use rustix::process::{Pid, test_kill_process_group};
use task::{OTHER, PAGE};

const WAIT: Duration = Duration::from_secs(6);
const CACHE_LIMIT: usize = 16 * 1024 * 1024;

// As in cli.rs, don't let a concurrent fork inherit a writable executable.
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

fn publish(label: &str) -> (Account, Running) {
    let mut librarian = Account::new(label);
    librarian.install();
    let town = librarian.home.join("town");
    fs::create_dir_all(town.join("archive")).unwrap();
    fs::write(town.join("page-07.txt"), PAGE).unwrap();
    fs::write(town.join("archive/other.txt"), OTHER).unwrap();

    let mut serve = librarian.run(&["serve", "./town"]);
    let review = read_through(&mut serve.stderr, "[y/N] ");
    for field in [
        "Standalone serve",
        "page-07.txt (5 B)",
        "archive/other.txt",
        "Anyone on this machine could read it",
    ] {
        assert!(review.contains(field), "{review}");
    }
    assert!(read_available(&mut serve.stdout).is_empty());
    assert_eq!(peer::network_sockets(serve.child.id()), 0);
    librarian.enter(&mut serve, "y");
    (librarian, serve)
}

fn published_link(link: &str) -> (Cid, SocketAddr) {
    let (root, address) = link
        .strip_prefix("collective://public/")
        .unwrap()
        .split_once("?draft=1&name=town&peer=")
        .unwrap();
    let root = Cid::from_text(root).unwrap();
    let address: SocketAddr = address.parse().unwrap();
    assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);
    (root, address)
}

#[test]
fn visitor_opens_the_suggested_page_in_four_actions() {
    let (mut librarian, mut serve) = publish("p");
    let mut visitor = Account::new("r");
    visitor.install();
    let link = visitor.copy_link(&mut serve);
    let (root, address) = published_link(&link);
    let mut join = visitor.run(&["join", &link]);
    let (out, joined) = join.prompt();
    assert!(joined.starts_with(&format!("Joined town at {root} (root verified).\n")));
    for field in [
        "Standalone reader",
        "To close it: 'leave town'",
        "DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)",
        "Donated: 0 B",
        "No listener. Sharing nothing.",
    ] {
        assert!(joined.contains(field), "{joined}");
    }
    assert!(out.is_empty());
    serve.expect_reads(1);

    let suggested = joined
        .lines()
        .find_map(|line| line.strip_prefix("Try: "))
        .expect("the verified root must suggest a file without a listing");
    let path = suggested.strip_prefix("open ").unwrap();
    visitor.enter(&mut join, suggested);
    let (out, receipt) = join.prompt();
    assert!(
        receipt.contains("Network: Direct (loopback only"),
        "{receipt}"
    );
    assert!(
        receipt.starts_with(&format!("VERIFIED {path} against {root} (5 B)\n")),
        "{receipt}"
    );
    assert_eq!(out, PAGE);
    serve.expect_reads(1);
    assert_eq!(
        visitor.actions,
        ["install", "copy link", "join", "open town/page-07.txt"]
    );
    assert_eq!(librarian.actions, ["install", "serve", "y"]);
    println!(
        "Public preview v1: {} visitor actions to first page; {} separate publisher actions",
        visitor.actions.len(),
        librarian.actions.len()
    );

    // Optional inspections and teardown are not inputs to the first read.
    let (help, _) = visitor.run(&["--help"]).finish();
    visitor.enter(&mut join, "help");
    let (out, prompt_help) = join.prompt();
    assert!(out.is_empty());
    let (reading, _) = visitor.run(&["status"]).finish();
    visitor.stop("reader", join);
    let (stopped, _) = visitor.run(&["status"]).finish();
    let (status, _) = librarian.run(&["status"]).finish();
    assert!(status.contains("Owner: Standalone serve"), "{status}");
    assert!(
        status.contains(&format!("Peer listener: {address}")),
        "{status}"
    );
    for (action, text) in [
        ("join", joined),
        ("open", receipt),
        ("reader help", prompt_help),
        ("shell help", help),
        ("status: reading", reading),
        ("status: sharing", status),
        ("status: stopped", stopped),
    ] {
        println!(
            "{action}: {} lines, {} bytes",
            text.lines().count(),
            text.len()
        );
    }
    serve.expect_reads(0);
    librarian.stop("share", serve);
    peer::assert_closed(address);
    visitor.uninstall("reader");
    librarian.uninstall("share");
}

#[test]
fn a_crashed_share_needs_explicit_recovery_and_fresh_consent() {
    let (mut publisher, mut serve) = publish("c");
    let (root, address) = published_link(&publisher.copy_link(&mut serve));
    serve.crash();
    peer::assert_closed(address);
    for args in [&["status"][..], &["stop"], &["host"], &["serve", "town"]] {
        publisher
            .run(args)
            .fails(1, "UNKNOWN: check the owning terminal");
        publisher.private_socket("share");
    }
    for args in [
        &["status", "--recover-stale"][..],
        &["stop", "--recover-stale", "--recover-stale"],
        &["stop", "--recover-stale", "extra"],
    ] {
        publisher.run(args).fails(2, "additional arguments");
        publisher.private_socket("share");
    }
    for _ in 0..2 {
        let (out, err) = publisher.run(&["stop", "--recover-stale"]).finish();
        assert_eq!(
            out,
            "Stopped. No host, readers, shares or peer listener. No automatic start.\n"
        );
        assert!(err.is_empty());
        publisher.released("share");
    }
    let mut restart = publisher.run(&["serve", "town"]);
    read_through(&mut restart.stderr, "[y/N] ");
    assert_eq!(peer::network_sockets(restart.child.id()), 0);
    publisher.enter(&mut restart, "y");
    let (fresh, address) = published_link(&publisher.copy_link(&mut restart));
    assert_eq!(fresh, root);
    publisher.stop("share", restart);
    peer::assert_closed(address);
    publisher.uninstall("share");
}

#[test]
fn joining_a_different_snapshot_with_the_same_name_keeps_only_the_confirmed_share() {
    let (mut publisher, mut source) = publish("d");
    let (root, upstream) = published_link(&publisher.copy_link(&mut source));
    let observer = peer::Observer::bind();
    for attached in [false, true] {
        let mut account = Account::new("a");
        account.install();
        let mut host = attached.then(|| account.run(&["host"]));
        if let Some(host) = &mut host {
            read_through(&mut host.stderr, "Serving: nothing\n");
        }
        let town = account.home.join("town");
        fs::create_dir(&town).unwrap();
        fs::write(town.join("local.txt"), OTHER).unwrap();
        let mut serve = account.run(&["serve", "town"]);
        read_through(&mut serve.stderr, "[y/N] ");
        account.enter(&mut serve, "y");
        let link = read_through(&mut serve.stdout, "\n");
        let link = link.strip_suffix('\n').unwrap();
        let (shared, address) = published_link(link);
        assert_ne!(shared, root);
        let mut owner = if let Some(host) = host {
            serve.finish();
            host
        } else {
            serve
        };
        let before = account.run(&["status"]).finish().0;
        assert_eq!(peer::network_sockets(owner.child.id()), 1);

        let mut join = account.run(&["join", &observer.link(&root)]);
        observer.forward(upstream, &root);
        let (notice, reader) = if attached {
            let (out, notice) = join.finish();
            assert!(out.is_empty());
            (notice, None)
        } else {
            let (out, notice) = join.prompt();
            assert!(out.is_empty());
            assert_eq!(peer::network_sockets(join.child.id()), 0);
            (notice, Some(join))
        };
        assert!(notice.contains("Separate confirmed share for anyone on this machine"));
        assert!(notice.contains("Leaving does not withdraw it"));
        for hidden in [
            "local.txt",
            "unrelated",
            "collective://",
            "127.0.0.1",
            &shared.to_text(),
        ] {
            assert!(!notice.contains(hidden), "{notice}");
        }
        let (status, _) = account.run(&["status"]).finish();
        assert!(status.contains(&format!("Joined town at {root}")));
        assert!(status.contains(&format!("Snapshot: town at {shared}")));
        assert!(status.contains(&format!("Peer listener: {address}")));
        assert_eq!(peer::network_sockets(owner.child.id()), 1);
        owner.expect_reads(0);
        observer.expect_no_dials();

        // A peer knowing the cached root still cannot fetch it from this share.
        let probe = link.replace(&shared.to_text(), &root.to_text());
        publisher
            .run(&["open", &probe, "local.txt"])
            .fails(4, "not held");
        owner.expect_reads(0);
        account.run(&["leave", "town"]).finish();
        if let Some(reader) = reader {
            assert!(reader.finish().0.is_empty());
        }
        assert_eq!(account.run(&["status"]).finish().0, before);
        let (out, _) = publisher.run(&["open", link, "local.txt"]).finish();
        assert_eq!(out.as_bytes(), OTHER);
        account.run(&["unserve"]).finish();
        peer::assert_closed(address);
        if attached {
            account.stop_command();
        }
        owner.finish();
        observer.expect_no_dials();
    }
    source.expect_reads(2);
    publisher.stop("share", source);
}

#[test]
fn browsing_stays_reader_only_and_publisher_loss_does_not_delete_a_name() {
    let (mut librarian, mut serve) = publish("s");
    let mut visitor = Account::new("v");
    visitor.install();
    let (root, address) = published_link(&visitor.copy_link(&mut serve));
    // Keep the citation, but observe the single peer hop in this second visit.
    let observer = peer::Observer::bind();
    let mut join = visitor.run(&["join", &observer.link(&root)]);
    let top = observer.forward(address, &root);
    let (out, notice) = join.prompt();
    assert!(
        out.is_empty() && notice.contains("root verified"),
        "{notice}"
    );
    visitor.private_socket("reader");
    let (cold, details) = visitor.run(&["status", "--verbose"]).finish();
    check_reader(&cold, &details, &root, top.len(), &join);
    assert_eq!(visitor.run(&["status"]).finish(), (cold, String::new()));
    for args in [&["help"][..], &["help", "--verbose"]] {
        visitor.run(args).finish();
        visitor.enter(&mut join, &args.join(" "));
        let (out, help) = join.prompt();
        assert!(out.is_empty() && help.contains("open town/page-07.txt"));
    }
    observer.expect_no_dials();

    visitor.enter(&mut join, "ls town");
    assert_eq!(join.prompt().0, b"archive/\npage-07.txt\n");
    observer.expect_no_dials();
    visitor.enter(&mut join, "ls town/archive");
    let archive = child(&root, &top, "archive");
    let listing = observer.forward(address, &archive);
    assert_eq!(join.prompt().0, b"other.txt\n");

    let page = child(&root, &top, "page-07.txt");
    let bad = visitor.run(&["open", "town/page-07.txt"]);
    observer.supply(&page, b"corrupt");
    bad.fails(
        6,
        "Integrity failure: peer bytes did not match the CID; discarded.",
    );
    let (after_failure, details) = visitor.run(&["status", "--verbose"]).finish();
    check_reader(
        &after_failure,
        &details,
        &root,
        top.len() + listing.len(),
        &join,
    );

    visitor.enter(&mut join, "open town/page-07.txt");
    let file = observer.forward(address, &page);
    let (out, receipt) = join.prompt();
    let verified = format!("VERIFIED town/page-07.txt against {root} (5 B)");
    assert_eq!(out, PAGE);
    assert!(receipt.contains(&verified), "{receipt}");
    visitor.enter(&mut join, "status --verbose");
    let (output, log) = join.prompt();
    let warm = String::from_utf8(output).unwrap();
    let details = log.strip_suffix("reader> ").unwrap();
    check_reader(
        &warm,
        details,
        &root,
        top.len() + listing.len() + file.len(),
        &join,
    );
    assert_eq!(
        visitor.run(&["status", "--verbose"]).finish(),
        (warm.clone(), details.to_owned())
    );
    observer.expect_no_dials();

    serve.expect_reads(3);
    librarian.stop("share", serve);
    peer::assert_closed(address);
    visitor.enter(&mut join, "open town/page-07.txt");
    let (out, receipt) = join.prompt();
    assert_eq!(out, PAGE);
    assert!(receipt.contains(&verified), "{receipt}");
    assert!(
        receipt.contains("Local cache; 0 peer requests"),
        "{receipt}"
    );
    observer.expect_no_dials();

    let miss = visitor.run(&["open", "town/archive/other.txt"]);
    observer.unavailable(address, &child(&archive, &listing, "other.txt"));
    miss.fails(4, "Unavailable from peers: unreachable.");
    visitor
        .run(&["open", "town/archive/absent.txt"])
        .fails(3, "No such name in the verified directory.");
    visitor.enter(&mut join, "ls town/archive");
    assert_eq!(join.prompt().0, b"other.txt\n");
    assert_eq!(visitor.run(&["status"]).finish().0, warm);
    observer.expect_no_dials();

    visitor.enter(&mut join, "leave town");
    let (out, log) = join.finish();
    assert!(out.is_empty() && log.contains("Left town."), "{log}");
    visitor.released("reader");
    visitor
        .run(&["open", "town/page-07.txt"])
        .fails(1, "Not joined.");
    visitor.uninstall("reader");
    librarian.uninstall("share");
    observer.expect_no_dials();
}

#[test]
fn a_full_cache_still_needs_the_peer_and_never_answers_a_reverse_read() {
    // The CLI publisher caps the whole encoded snapshot at 16 MiB. Supply
    // a larger draft from the witness: distinct data alone fills that budget.
    let mut contents = vec![0; CACHE_LIMIT];
    for (i, part) in contents.chunks_mut(MAX_DATA_BYTES).enumerate() {
        part[0] = u8::try_from(i).unwrap();
    }
    let snapshot = build_snapshot(
        &[SnapshotEntry::File {
            path: "book",
            bytes: &contents,
        }],
        SnapshotLimits {
            max_entries: 1,
            max_content_bytes: CACHE_LIMIT as u64,
        },
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    // One file, emitted after its distinct data leaves and before the root.
    let (root, children) = snapshot.objects().split_last().unwrap();
    let (file, data) = children.split_last().unwrap();
    let (overflow, retained) = data.split_last().unwrap();
    let used = root.raw_bytes().len()
        + file.raw_bytes().len()
        + retained
            .iter()
            .map(|part| part.raw_bytes().len())
            .sum::<usize>();
    assert!(used <= CACHE_LIMIT && used + overflow.raw_bytes().len() > CACHE_LIMIT);

    let mut visitor = Account::new("b");
    visitor.install();
    let observer = peer::Observer::bind();
    let mut join = visitor.run(&["join", &observer.link(root.cid())]);
    observer.supply(root.cid(), root.raw_bytes());
    assert!(join.prompt().0.is_empty());
    visitor.enter(&mut join, "open town/book");
    observer.supply(file.cid(), file.raw_bytes());
    for part in data {
        observer.supply(part.cid(), part.raw_bytes());
    }
    join.expect_book(&contents);
    let (full, details) = visitor.run(&["status", "--verbose"]).finish();
    check_reader(&full, &details, root.cid(), used, &join);

    visitor.enter(&mut join, "open town/book");
    let mut connection = observer.reply(overflow.cid(), overflow.raw_bytes(), "keep-alive");
    join.expect_book(&contents);
    // Probe the one live outbound connection while the reader owns the cache.
    assert_eq!(peer::network_sockets(join.child.id()), 1);
    connection
        .write_all(&peer::get(retained[0].cid(), "close"))
        .unwrap();
    visitor.enter(&mut join, "status --verbose");
    let (out, log) = join.prompt();
    assert_eq!(out, full.as_bytes());
    assert_eq!(log, format!("{details}reader> "));
    assert_eq!(rustix::io::ioctl_fionread(&connection).unwrap(), 0);
    visitor.stop("reader", join);
    peer::expect_no_reply(connection);
    visitor.uninstall("reader");
    observer.expect_no_dials();
}

#[test]
fn tor_only_never_dials_and_a_failed_join_leaves_nothing_running() {
    let mut visitor = Account::new("f");
    visitor.install();
    let observer = peer::Observer::bind();
    let root = Cid::from_draft_sha256(b"expected root");
    let link = observer.link(&root);
    visitor
        .run(&["join", &format!("{link}&net=tor")])
        .fails(2, "Tor-only input unsupported");
    visitor
        .run(&["open", &link, "page-07.txt", "--tor-only"])
        .fails(2, "Tor-only input unsupported");
    observer.expect_no_dials();
    assert!(!visitor.home.join("c").try_exists().unwrap());

    let join = visitor.run(&["join", &link]);
    observer.supply(&root, b"wrong root");
    join.fails(6, "Integrity failure");
    visitor.uninstall("reader");
    observer.expect_no_dials();
}

fn child(parent: &Cid, bytes: &[u8], name: &str) -> Cid {
    let directory = Directory::decode(
        &ObjectRef::public(parent.clone()),
        bytes,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    directory.lookup(name).unwrap().unwrap().child.cid().clone()
}

fn check_reader(status: &str, details: &str, root: &Cid, used: usize, join: &Running) {
    assert!((1..=CACHE_LIMIT).contains(&used));
    for field in [
        "Owner: Standalone reader",
        "Readers: 1 joined",
        "Peer listener: none | Serving: nothing",
        &format!("Joined town at {root}"),
        "Evictable RAM cache, never served",
        "Donated: 0 B",
        "Offline copies: none | Announcing: no",
    ] {
        assert!(status.contains(field), "{status}");
    }
    assert!(!status.contains(" B used") && !status.contains("slots"));
    assert!(details.contains("Reader slots: 1/8 occupied"));
    assert!(details.contains(&format!("Cache: {used} B used / {CACHE_LIMIT} B limit")));
    assert!(details.contains(&format!("town: {used} B cached")));
    assert_eq!(peer::network_sockets(join.child.id()), 0);
}

struct Account {
    home: PathBuf,
    actions: Vec<String>,
}

impl Account {
    fn new(label: &str) -> Self {
        // Keep even the macOS temporary path plus /c/reader/control.sock short.
        let home = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("cw{}-{label}", process::id()));
        fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
        Self {
            home,
            actions: Vec::new(),
        }
    }

    fn install(&mut self) {
        let _guard = SPAWN_LOCK.lock().unwrap();
        fs::copy(
            env!("CARGO_BIN_EXE_collective"),
            self.home.join("collective"),
        )
        .unwrap();
        self.actions.push("install".into());
    }

    fn copy_link(&mut self, publisher: &mut Running) -> String {
        let line = read_through(&mut publisher.stdout, "\n");
        assert_eq!(peer::network_sockets(publisher.child.id()), 1);
        self.actions.push("copy link".into());
        line.strip_suffix('\n').unwrap().to_owned()
    }

    fn run(&mut self, args: &[&str]) -> Running {
        let (stdout, out) = capture();
        let (stderr, err) = capture();
        self.actions.push(args[0].into());
        let _guard = SPAWN_LOCK.lock().unwrap();
        let child = profile::command(self.home.join("collective"))
            .args(args)
            .current_dir(&self.home)
            .env("HOME", &self.home)
            .env("TMPDIR", &self.home)
            .env("COLLECTIVE_CONTROL_DIR", self.home.join("c"))
            .process_group(0)
            .stdout(out)
            .stderr(err)
            .spawn()
            .unwrap();
        profile::expect_profile(child.id());
        Running {
            child,
            stdout,
            stderr,
        }
    }

    fn enter(&mut self, process: &mut Running, line: &str) {
        assert!(!line.contains(['\r', '\n']));
        self.actions.push(line.into());
        writeln!(process.child.stdin.as_mut().unwrap(), "{line}").unwrap();
    }

    fn private_socket(&self, role: &str) {
        let dir = self.home.join("c");
        let socket = dir.join(role).join("control.sock");
        let meta = fs::symlink_metadata(&socket).unwrap();
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.mode() & 0o777, 0o600);
        for path in [dir.join(role), dir] {
            assert_eq!(fs::symlink_metadata(path).unwrap().mode() & 0o777, 0o700);
        }
    }

    fn released(&self, role: &str) {
        let dir = self.home.join("c");
        assert_entries(&dir, &[role]);
        assert_entries(&dir.join(role), &[]);
        for path in [dir.join(role), dir] {
            let mut probe = lease::Lease::new(fs::File::open(path).unwrap());
            assert!(probe.try_lock().unwrap(), "IPC lease still held");
            probe.release().unwrap();
        }
    }

    fn stop_command(&mut self) {
        let (result, _) = self.run(&["stop"]).finish();
        assert!(result.starts_with("Stopped."), "{result}");
    }

    fn stop(&mut self, role: &str, owner: Running) {
        self.private_socket(role);
        self.stop_command();
        let (extra, log) = owner.finish();
        assert!(extra.is_empty(), "{extra}");
        assert!(!log.contains("Peer read:"), "{log}");
        self.released(role);
    }

    fn uninstall(mut self, role: &str) {
        // Check before any no-op stop or test-directory cleanup can hide a leak.
        self.released(role);
        self.stop_command();
        self.stop_command();
        let (status, details) = self.run(&["status", "--verbose"]).finish();
        assert!(
            status.starts_with("Stopped.") && details.contains("Cache: 0 B used /"),
            "{status} {details}"
        );
        fs::remove_file(self.home.join("collective")).unwrap();
        self.released(role);
        // Include hidden files and startup entries anywhere in the isolated home.
        if role == "share" {
            assert_entries(&self.home, &["c", "town"]);
            let town = self.home.join("town");
            assert_entries(&town, &["archive", "page-07.txt"]);
            assert_entries(&town.join("archive"), &["other.txt"]);
            for (name, original) in [("page-07.txt", PAGE), ("archive/other.txt", OTHER)] {
                let path = town.join(name);
                assert!(fs::symlink_metadata(&path).unwrap().is_file());
                assert_eq!(fs::read(path).unwrap(), original);
            }
        } else {
            assert_entries(&self.home, &["c"]);
        }
    }
}

fn assert_entries(dir: &Path, expected: &[&str]) {
    assert!(fs::symlink_metadata(dir).unwrap().is_dir());
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, expected, "unexpected contents of {dir:?}");
}

impl Drop for Account {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.home).unwrap();
    }
}

struct Running {
    child: Child,
    stdout: UnixStream,
    stderr: UnixStream,
}

impl Running {
    fn crash(mut self) {
        crash::for_recovery(&mut self.child);
    }

    fn expect_reads(&mut self, expected: usize) {
        // The publisher logs before replying, and the prompt follows the reply.
        let log = String::from_utf8(read_available(&mut self.stderr)).unwrap();
        assert_eq!(log.matches("Peer read:").count(), expected, "{log}");
    }

    fn prompt(&mut self) -> (Vec<u8>, String) {
        let log = read_through(&mut self.stderr, "reader> ");
        (read_available(&mut self.stdout), log)
    }

    fn expect_book(&mut self, contents: &[u8]) {
        // Drain the file before waiting for the prompt: it exceeds a socket buffer.
        let mut bytes = vec![0; contents.len()];
        self.stdout.read_exact(&mut bytes).unwrap();
        assert!(bytes == contents);
        let (extra, log) = self.prompt();
        assert!(
            extra.is_empty() && log.contains("VERIFIED town/book"),
            "{log}"
        );
    }

    fn fails(self, code: i32, reason: &str) {
        let (out, err) = self.finish_with(code);
        assert!(out.is_empty() && !err.contains("VERIFIED"), "{out} {err}");
        assert!(err.contains(reason), "{err}");
    }

    fn finish(self) -> (String, String) {
        self.finish_with(0)
    }

    fn finish_with(mut self, code: i32) -> (String, String) {
        let group = Pid::from_raw(self.child.id().try_into().unwrap()).unwrap();
        let status = wait_for(|| self.child.try_wait().unwrap());
        assert_eq!(
            test_kill_process_group(group),
            Err(rustix::io::Errno::SRCH),
            "a child of collective is still running"
        );
        let mut out = String::new();
        let mut err = String::new();
        self.stdout.read_to_string(&mut out).unwrap();
        self.stderr.read_to_string(&mut err).unwrap();
        assert_eq!(status.code(), Some(code), "{status}: {err}");
        (out, err)
    }
}

#[track_caller]
fn wait_for<T>(mut poll: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(start.elapsed() < WAIT, "walkthrough timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            let status = self.child.wait().unwrap();
            if status.code().is_none() {
                profile::killed_child(self.child.id());
            }
        }
    }
}

// Socket pairs give stdout and stderr deadlines even for prompts without a newline.
fn capture() -> (UnixStream, OwnedFd) {
    let (reader, writer) = UnixStream::pair().unwrap();
    reader.set_read_timeout(Some(WAIT)).unwrap();
    (reader, writer.into())
}

fn read_through(stream: &mut UnixStream, suffix: &str) -> String {
    let start = Instant::now();
    let mut bytes = Vec::new();
    let mut chunk = [0; 1024];
    while !bytes.ends_with(suffix.as_bytes()) {
        let n = stream
            .read(&mut chunk)
            .unwrap_or_else(|error| panic!("waiting for {suffix:?}: {error}"));
        assert!(
            n != 0 && start.elapsed() < WAIT,
            "expected {suffix:?}, got {:?}",
            String::from_utf8_lossy(&bytes)
        );
        bytes.extend_from_slice(&chunk[..n]);
    }
    String::from_utf8(bytes).unwrap()
}

fn read_available(stream: &mut UnixStream) -> Vec<u8> {
    let available = rustix::io::ioctl_fionread(&*stream).unwrap();
    let mut bytes = vec![0; available as usize];
    stream.read_exact(&mut bytes).unwrap();
    bytes
}
