//! Installed public snapshot walkthroughs (ADRs 0019, 0028 and 0039).
//! Match the binary's override guard: never exercise the real account registry.
#![cfg(all(debug_assertions, any(target_os = "linux", target_os = "macos")))]

#[path = "support/crash.rs"]
mod crash;
#[path = "walkthrough/evidence.rs"]
mod evidence;
#[path = "../src/control/endpoint/lease.rs"]
mod lease;
#[path = "walkthrough/navigation.rs"]
mod navigation;
#[path = "walkthrough/peer.rs"]
mod peer;
#[path = "support/profile.rs"]
mod profile;
#[path = "walkthrough/shares.rs"]
mod shares;
#[path = "walkthrough/task/mod.rs"]
mod task;

use std::fs;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{self, Child};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::{File, MAX_DATA_BYTES};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{Cid, FormatPolicy, ObjectRef};
use evidence::Trial;
use navigation::Navigation;
use rustix::process::{Pid, Signal, kill_process, test_kill_process_group};
use serde_json::json;
use task::schema::{Action, Actor, Observation};
use task::{CACHE, DIRECT, OTHER, PAGE, ROOT_PROMPT};

const WAIT: Duration = Duration::from_secs(6);
const CACHE_LIMIT: usize = 16 * 1024 * 1024;
const STOPPED: &str = "Stopped. No host, readers, shares or peer listener. No automatic start.\n";

// As in cli.rs, don't let a concurrent fork inherit a writable executable.
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

fn prepare(librarian: &mut Account<'_>) {
    librarian.install();
    let town = librarian.home.join("town");
    fs::create_dir_all(town.join("archive")).unwrap();
    fs::write(town.join("page-07.txt"), PAGE).unwrap();
    fs::write(town.join("archive/other.txt"), OTHER).unwrap();
}

fn review(librarian: &mut Account<'_>, host: Option<&Running>) -> Running {
    // The versioned walkthrough records the exact compatibility spelling.
    let mut serve = librarian.run(&["serve", "./town"]);
    let review = read_through(&mut serve.stderr, "[y/N] ");
    for field in [
        &format!(
            "Snapshot: {:?} | Link name: town",
            librarian.home.join("town")
        ),
        "Actual folder, not a saved edition",
        "Working-folder exclusions and ignore rules do not apply",
        &format!("Root: {}", task::town_root().unwrap()),
        "page-07.txt (5 B)",
        "archive/other.txt (9 B)",
        "Files: 2 | Size: 14 B",
        DIRECT,
        "Donated: 0 B",
        "Anyone on this machine could read it and keep copies.",
        "collective unshare",
    ] {
        assert!(review.contains(field), "{review}");
    }
    if let Some(host) = host {
        assert!(review.contains("Attached to host"));
        assert!(review.contains("Closing this tab will NOT stop sharing."));
        assert!(review.contains("foreground host exits?"));
        assert_eq!(peer::network_sockets(host.child.id()), 0);
    } else {
        assert!(review.contains("Standalone share"));
        assert!(review.contains("Ctrl-C here or this terminal closes?"));
    }
    assert!(!review.contains("collective://"));
    assert!(read_available(&mut serve.stdout).is_empty());
    assert_eq!(peer::network_sockets(serve.child.id()), 0);
    if let Some((trial, _)) = librarian.trial {
        trial.observe(Observation::SharePrompt);
    }
    serve
}

fn publish(mut librarian: Account<'_>) -> (Account<'_>, Running, String) {
    prepare(&mut librarian);
    let mut serve = review(&mut librarian, None);
    librarian.enter(&mut serve, "y");
    let link = serve.link("town");
    let (root, _) = published_link(&link);
    assert_eq!(root.to_text(), task::town_root().unwrap());
    if let Some((trial, _)) = librarian.trial {
        trial.observe(Observation::PublicLink {
            root: root.to_text(),
        });
    }
    (librarian, serve, link)
}

fn published_link(link: &str) -> (Cid, SocketAddr) {
    named_publication("town", link)
}

fn named_publication(name: &str, link: &str) -> (Cid, SocketAddr) {
    let (root, address) = link
        .strip_prefix("collective://public/")
        .unwrap()
        .split_once(&format!("?draft=1&name={name}&peer="))
        .unwrap();
    let root = Cid::from_text(root).unwrap();
    let address: SocketAddr = address.parse().unwrap();
    assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);
    assert_eq!(
        link,
        format!("collective://public/{root}?draft=1&name={name}&peer={address}")
    );
    (root, address)
}

#[test]
fn visitor_opens_the_suggested_page_in_four_actions() {
    let trial = Trial::new();
    let (mut librarian, mut serve, public) = publish(trial.account("p", Actor::Owner));
    let mut visitor = trial.account("r", Actor::Newcomer);
    visitor.install();
    let link = visitor.copy_link(&public);
    let (_, address) = published_link(&link);
    let mut join = visitor.run(&["join", &link]);
    let (out, joined) = join.prompt();
    trial.terminal(&out, &joined);
    trial.requests(serve.reads(), 1);

    let suggested = joined
        .lines()
        .find_map(|line| line.strip_prefix("Try: "))
        .expect("the verified root must suggest a file without a listing");
    assert_eq!(suggested, "open town/page-07.txt");
    visitor.enter(&mut join, suggested);
    let (out, receipt) = join.prompt();
    trial.terminal(&out, &receipt);
    trial.requests(serve.reads(), 1);
    let report = trial.first_page().unwrap();
    assert_eq!(report["install_to_first_page_steps"], 4);
    assert_eq!(report["owner_actions"], 3);
    trial.finish(Some("install_to_first_page_steps"));
    println!(
        "Public preview v1: {} visitor actions to first page; {} separate publisher actions",
        report["newcomer_actions"], report["owner_actions"]
    );

    // Optional inspections and teardown are not inputs to the first read.
    let (help, _) = visitor.run(&["--help"]).finish();
    visitor.enter(&mut join, "help");
    let (out, prompt_help) = join.prompt();
    assert!(out.is_empty());
    let (reading, _) = visitor.run(&["status"]).finish();
    assert!(reading.contains("Peer listener: none | Serving: nothing"));
    assert!(reading.contains("Donated: 0 B"));
    visitor.stop("reader", join);
    let (stopped, _) = visitor.run(&["status"]).finish();
    assert!(stopped.starts_with(STOPPED));
    let (status, details) = librarian.run(&["status", "--verbose"]).finish();
    assert!(status.contains("Owner: Standalone share"), "{status}");
    assert!(
        details.contains(&format!("Peer listener: {address}")),
        "{details}"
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
fn one_shot_uses_the_supplied_path_and_keeps_no_session() {
    let trial = Trial::new();
    let (mut owner, mut serve, public) = publish(trial.account("o", Actor::Owner));
    let (root, address) = published_link(&public);
    let observer = peer::Observer::bind();
    let mut visitor = trial.account("u", Actor::Newcomer);
    visitor.install();
    let link = visitor.copy_link(&observer.link(&root));
    let path = visitor.copy_path("page-07.txt");
    let read = visitor.run(&["open", &link, &path]);
    let top = observer.forward(address, &root);
    observer.forward(address, &child(&root, &top, &path));
    let (out, receipt) = read.finish();
    trial.requests(observer.take_requests(), 2);
    serve.expect_reads(2);
    trial.verified(
        out.as_bytes(),
        &receipt,
        &format!("VERIFIED {path} against {root} (5 B)\n{DIRECT} | Standalone, one read\n"),
    );
    trial.finish(Some("one_shot_steps"));
    visitor.stopped();
    assert_entries(&visitor.home, &["collective"]);
    observer.expect_no_dials();
    owner.stop("share", serve);
    peer::assert_closed(address);
    owner.uninstall("share");
}

#[test]
fn foreground_host_keeps_the_reader_after_the_join_client_exits() {
    let trial = Trial::new();
    let (mut owner, mut serve, public) = publish(trial.account("h", Actor::Owner));
    let (root, address) = published_link(&public);
    let observer = peer::Observer::bind();
    let mut visitor = trial.account("j", Actor::Newcomer);
    visitor.install();
    let link = visitor.copy_link(&observer.link(&root));
    let host = visitor.host();
    let join = visitor.run(&["join", &link]);
    let top = observer.forward(address, &root);
    let (out, notice) = join.finish();
    trial.requests(observer.take_requests(), 1);
    assert!(out.is_empty());
    assert_eq!(
        notice,
        format!(
            "Joined town at {root} (root verified).\nTry: collective open town/page-07.txt\n\
             Foreground host keeps this reader until 'collective leave town' or host exit.\n\
             {DIRECT} | Donated: 0 B\nNo listener. Sharing nothing.\n"
        )
    );
    let (status, _) = visitor.run(&["status"]).finish();
    assert!(status.contains("Owner: Foreground host | Readers: 1 joined"));
    assert!(status.contains(&format!("Joined town at {root}")));
    assert!(status.contains("Peer listener: none | Serving: nothing"));
    assert_eq!(peer::network_sockets(host.child.id()), 0);
    trial.requests(observer.take_requests(), 0);

    let read = visitor.run(&["open", "town/page-07.txt"]);
    observer.forward(address, &child(&root, &top, "page-07.txt"));
    let (out, receipt) = read.finish();
    trial.verified(
        out.as_bytes(),
        &receipt,
        &format!("VERIFIED town/page-07.txt against {root} (5 B)\n{DIRECT} | Attached to host\n"),
    );
    trial.requests(observer.take_requests(), 1);
    let (left, log) = visitor.run(&["leave", "town"]).finish();
    assert!(log.is_empty());
    assert!(left.starts_with("Left town. Reader closed. Foreground host still running (idle)."));
    visitor.idle(&host);
    visitor.stop("host", host);
    visitor.stopped();
    trial.requests(observer.take_requests(), 0);
    trial.finish(Some("hosted_reader_steps"));
    serve.expect_reads(2);
    owner.stop("share", serve);
    peer::assert_closed(address);
    visitor.uninstall("host");
    owner.uninstall("share");
    observer.expect_no_dials();
}

#[test]
fn host_requires_consent_and_withdraws_the_share_before_stopping() {
    let trial = Trial::new();
    let mut owner = trial.account("w", Actor::Owner);
    prepare(&mut owner);
    let mut host = owner.host();
    let mut declined = review(&mut owner, Some(&host));
    owner.enter(&mut declined, "n");
    declined.fails(
        1,
        "Sharing declined. Nothing shared by this request. Foreground host still running.",
    );
    owner.idle(&host);

    let mut offer = review(&mut owner, Some(&host));
    owner.enter(&mut offer, "y");
    let (out, notice) = offer.finish();
    assert_eq!(
        notice,
        "Serving town. No live updates. To withdraw: collective unshare town\n"
    );
    let (root, address) = published_link(out.strip_suffix('\n').unwrap());
    assert_eq!(root.to_text(), task::town_root().unwrap());
    assert_eq!(peer::network_sockets(host.child.id()), 1);
    let (status, err) = owner.run(&["status"]).finish();
    assert!(err.is_empty());
    for field in [
        "Owner: Foreground host | Readers: 0 joined",
        "Serving: 1 snapshot until 'collective unshare' or the host exits.",
        &format!("Snapshot: town at {root}"),
        "Peer listener: 1 (anyone on this machine)",
        "Donated: 0 B",
        "Announcing: no",
    ] {
        assert!(status.contains(field), "{status}");
    }
    let connection = TcpStream::connect_timeout(&address, WAIT).unwrap();
    connection.set_read_timeout(Some(WAIT)).unwrap();
    let (withdrawn, err) = owner.run(&["unserve"]).finish();
    assert!(err.is_empty());
    assert_eq!(
        withdrawn,
        "Sharing withdrawn. Peer listener closed. Others may still have copies.\n\
         Foreground host still running (idle). To end it: collective stop.\n"
    );
    peer::expect_no_reply(connection);
    peer::assert_closed(address);
    trial.requests(host.reads(), 0);
    owner.idle(&host);
    owner.stop("host", host);
    owner.stopped();
    peer::assert_closed(address);
    trial.finish(Some("sharing_consent_steps"));
    owner.uninstall("host");
}

#[test]
fn a_crashed_share_needs_explicit_recovery_and_fresh_consent() {
    let trial = Trial::new();
    let (mut publisher, mut serve, public) = publish(trial.account("c", Actor::Owner));
    let (root, address) = published_link(&public);
    trial.requests(serve.reads(), 0);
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
        assert_eq!(out, STOPPED);
        assert!(err.is_empty());
        publisher.released("share");
    }
    publisher.stopped();
    let mut restart = review(&mut publisher, None);
    publisher.enter(&mut restart, "y");
    let (fresh, address) = published_link(&restart.link("town"));
    assert_eq!(fresh, root);
    trial.requests(restart.reads(), 0);
    publisher.stop("share", restart);
    peer::assert_closed(address);
    publisher.stopped();
    trial.finish(Some("crash_recovery_steps"));
    publisher.uninstall("share");
}

#[test]
fn joining_a_different_snapshot_with_the_same_name_keeps_only_the_confirmed_share() {
    let (mut publisher, mut source, public) = publish(Account::new("d"));
    let (root, upstream) = published_link(&public);
    let observer = peer::Observer::bind();
    for attached in [false, true] {
        let mut account = Account::new("a");
        account.install();
        let host = attached.then(|| account.host());
        let Share {
            mut owner,
            link,
            root: shared,
            address,
        } = account.share("town", &[("local.txt", OTHER)], host);
        assert_ne!(shared, root);
        let before = account.run(&["status"]).finish().0;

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
        let (status, details) = account.run(&["status", "--verbose"]).finish();
        assert!(status.contains(&format!("Joined town at {root}")));
        assert!(status.contains(&format!("Snapshot: town at {shared}")));
        assert!(details.contains(&format!("Peer listener: {address}")));
        assert!(status.contains("also a joined reader"));
        assert!(
            account
                .run(&["shares"])
                .finish()
                .0
                .contains("also a joined reader")
        );
        account
            .run(&["link", "town"])
            .fails(1, "share and a reader");
        assert_eq!(
            account.run(&["link", "--share", "town"]).finish(),
            (format!("{link}\n"), String::new())
        );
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
        let (out, _) = publisher.run(&["open", &link, "local.txt"]).finish();
        assert_eq!(out.as_bytes(), OTHER);
        account.run(&["unshare"]).finish();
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

struct Visit {
    notices: Share,
    prompt: Option<Running>,
    town_directory: Vec<u8>,
    music_root_bytes: usize,
    song: Cid,
}

fn join_both(account: &mut Account<'_>, run: &Navigation, town: &Share, music: &Share) -> Visit {
    run.trial.step("setup");
    let host = run.attached.then(|| {
        let host = account.host();
        run.local("idle");
        host
    });
    let (out, hint) = account.run(&["ls"]).finish();
    assert!(out.is_empty() && hint.contains("No collections joined"));
    run.local("empty");
    let notices = account.share("notices", &[("hours.txt", b"9-12\n")], host);
    run.confirmed("notices", &notices);
    let mut prompt = None;
    let mut join = |name: &str, source: &Share, route: &peer::Observer| {
        let (directory, notice) =
            account.join_observed(run.attached, &mut prompt, name, &source.link, route);
        run.joined(name, &source.root, &notice);
        directory
    };
    run.trial.step("join-town");
    let town_directory = join("town", town, &run.town);
    run.trial.step("join-music");
    let music_directory = join("music", music, &run.music);
    let song = child(&music.root, &music_directory, "page-07.txt");

    let names = "music\ntown\n";
    assert_eq!(account.run(&["ls"]).finish(), (names.into(), String::new()));
    run.local("both_aliases");
    let (status, log) = account.run(&["status"]).finish();
    assert!(log.is_empty());
    let state = run.status(&status, Some(&town.root), &music.root, &notices);
    run.local(state.clone());
    let (help, log) = account.run(&["help"]).finish();
    assert!(log.is_empty() && help.contains("List joined names without contacting peers"));
    assert!(help.contains("open <alias>/<path>") && help.contains("Close one reader, not a share"));
    run.local("shell_help");
    if let Some(reader) = &mut prompt {
        for (command, expected, check) in [
            ("ls", names, json!("both_aliases")),
            ("status", &status, state),
        ] {
            account.enter(reader, command);
            let (out, log) = reader.prompt();
            assert_eq!(out, expected.as_bytes());
            assert_eq!(log, ROOT_PROMPT);
            run.local(check);
        }
        account.enter(reader, "help");
        let (out, help) = reader.prompt();
        assert!(out.is_empty() && help.contains("open <alias>/<path>"));
        assert!(
            help.contains("'cd /' returns here") && help.contains("closes one reader, not a share")
        );
        run.local("root_help");
        assert_eq!(peer::network_sockets(reader.child.id()), 0);
    }
    assert_eq!(peer::network_sockets(notices.owner.child.id()), 1);
    Visit {
        notices,
        prompt,
        town_directory,
        music_root_bytes: music_directory.len(),
        song,
    }
}

fn lose_owner(
    account: &mut Account<'_>,
    visitor: &mut Account<'_>,
    visit: Visit,
    run: &Navigation,
) {
    let Visit {
        notices,
        prompt,
        song,
        ..
    } = visit;
    // Wait for dispatch, then lose the control connection before the file reply.
    run.trial.step("owner-loss");
    let pending = account.run(&["open", "music/page-07.txt"]);
    let stalled = run.music.expect_get(&song);
    if let Some(mut reader) = prompt {
        drop(reader.child.stdin.take());
        let (out, log) = reader.finish();
        assert!(
            out.is_empty() && log.contains("Standalone reader ended. Still serving 1 snapshot")
        );
    } else {
        kill_process(Pid::from_child(&notices.owner.child), Signal::INT).unwrap();
    }
    peer::expect_no_reply(stalled);
    pending.fails(1, "UNKNOWN: check the owning terminal");
    run.check(0, 1, json!({"failure": "owner_lost", "exit": 1}));
    if run.attached {
        let (out, log) = notices.owner.finish_with(130);
        assert!(out.is_empty() && log.contains("Its readers and shares are closed."));
        account.released("host");
    } else {
        run.read_notices(visitor, &notices);
        account.stop_command();
        let (out, log) = notices.owner.finish();
        assert!(out.is_empty());
        run.check_log(&log);
        account.released_roles(&["reader", "share"]);
        run.local("stopped");
    }
    peer::assert_closed(notices.address);
    account.stopped();
    run.local(json!({"recovery": "owner_lost"}));
}

fn reject_file_as_third_join(
    account: &mut Account<'_>,
    visit: &mut Visit,
    music: &Share,
    run: &Navigation,
) {
    // A valid file is not a directory. The failed join must not claim a
    // slot or pre-populate music's cache with the page.
    run.trial.step("failed-join");
    let before = account.run(&["status", "--verbose"]).finish();
    let used = visit.town_directory.len() + visit.music_root_bytes;
    assert!(before.1.contains("Reader slots: 2/8 occupied"));
    assert!(
        before
            .1
            .contains(&format!("Cache: {used} B used / {CACHE_LIMIT} B limit"))
    );
    run.local("roots_only");
    let route = &run.music;
    let link = account.copy_link(&route.named_link("extra", &visit.song));
    let failure = if let Some(reader) = &mut visit.prompt {
        account.enter(reader, &format!("join {link}"));
        route.forward(music.address, &visit.song);
        let (out, err) = reader.prompt();
        assert!(out.is_empty() && err.contains("(exit 7)"));
        err
    } else {
        let join = account.run(&["join", &link]);
        route.forward(music.address, &visit.song);
        let (out, err) = join.finish_with(7);
        assert!(out.is_empty());
        err
    };
    let (code, prompt) = if run.attached {
        ("", "")
    } else {
        (" (exit 7)", ROOT_PROMPT)
    };
    assert_eq!(
        failure,
        format!(
            "Bytes intact; expected a valid public directory. Request a corrected snapshot.{code}\n{DIRECT}\n{prompt}"
        )
    );
    run.check(0, 1, json!({"failure": "invalid_directory", "exit": 7}));
    assert_eq!(account.run(&["status", "--verbose"]).finish(), before);
    run.local(json!({"recovery": "invalid_directory"}));
    assert_eq!(
        account.run(&["ls"]).finish(),
        ("music\ntown\n".into(), String::new())
    );
    run.local("both_aliases");
}

fn check_relative_paths(
    account: &mut Account<'_>,
    reader: &mut Running,
    town: &Cid,
    run: &Navigation,
) {
    let archive = "[/town/archive] reader> ";
    account.enter(reader, "cd town/archive");
    assert_eq!(
        reader.prompt_at(archive),
        (vec![], format!("{CACHE}\n{archive}"))
    );
    run.local("in_archive");
    account.enter(reader, "help");
    let (out, help) = reader.prompt_at(archive);
    assert!(out.is_empty() && help.contains("relative to /town/archive."));
    assert!(
        help.contains("'cd /' returns to the joined names")
            && help.contains("'leave' closes town.")
    );
    run.local("relative_help");
    account.enter(reader, "open music/page-07.txt");
    let (out, err) = reader.prompt_at(archive);
    assert!(out.is_empty());
    assert_eq!(
        err,
        format!("{ABSENT} (exit 3)\nEdition: {town}\n{CACHE}\n{archive}")
    );
    run.local(json!({"failure": "wrong_root", "exit": 3, "root": town.to_text()}));

    account.enter(reader, "cd /");
    assert_eq!(reader.prompt(), (vec![], ROOT_PROMPT.into()));
    run.local(json!({"recovery": "wrong_root"}));
    let here = "[/town] reader> ";
    account.enter(reader, "cd town");
    assert_eq!(reader.prompt_at(here), (vec![], format!("{CACHE}\n{here}")));
    run.local("in_town");
    account.enter(reader, "open music/page-07.txt");
    let (out, receipt) = reader.prompt_at(here);
    assert_eq!(out, b"Band\n");
    assert_eq!(
        receipt,
        format!(
            "VERIFIED town/music/page-07.txt against {town} (5 B)\n{CACHE} | Standalone reader\n{here}"
        )
    );
    run.local(run.trial.page("town/music/page-07.txt", town, &out));
}

const ABSENT: &str =
    "No such name in the verified directory. List it with 'ls' and check spelling and case.";

#[test]
fn two_collections_foreground_host() {
    two_collections("h", true, false);
}

#[test]
fn two_collections_standalone_prompt() {
    two_collections("s", false, false);
}

#[test]
fn two_collections_foreground_host_recovery() {
    two_collections("hr", true, true);
}

#[test]
fn two_collections_standalone_prompt_recovery() {
    two_collections("sr", false, true);
}

fn two_collections(label: &str, attached: bool, recovery: bool) {
    let run = Navigation::new(attached);
    let trial = &run.trial;
    let mut librarian = trial.account(&format!("t{label}"), Actor::Owner);
    librarian.install();
    let mut town = librarian.share(
        "town",
        &[
            ("page-07.txt", PAGE),
            ("archive/notes.txt", &vec![b'N'; MAX_DATA_BYTES + 1]),
            ("music/page-07.txt", b"Band\n"),
        ],
        None,
    );
    run.confirmed("town", &town);
    let mut musician = trial.account(&format!("m{label}"), Actor::Owner);
    musician.install();
    let mut music = musician.share("music", &[("page-07.txt", b"Waltz\n")], None);
    run.confirmed("music", &music);
    let mut account = trial.account(&format!("x{label}"), Actor::Newcomer);
    account.install();
    if recovery {
        let first = join_both(&mut account, &run, &town, &music);
        lose_owner(&mut account, &mut librarian, first, &run);
    }

    // A fresh visit needs fresh consent and both root fetches again.
    let mut visit = join_both(&mut account, &run, &town, &music);
    town.owner.expect_reads(1 + usize::from(recovery));
    music.owner.expect_reads(1 + usize::from(recovery));
    if recovery {
        reject_file_as_third_join(&mut account, &mut visit, &music, &run);
    }
    let Visit {
        notices,
        mut prompt,
        town_directory,
        music_root_bytes,
        song,
    } = visit;

    trial.step("open-town");
    let page = child(&town.root, &town_directory, "page-07.txt");
    run.open(
        &mut account,
        prompt.as_mut(),
        "town/page-07.txt",
        &town.root,
        [1, 0],
        || {
            run.town.forward(town.address, &page);
        },
    );
    trial.step("open-music");
    let song_bytes = run.open(
        &mut account,
        prompt.as_mut(),
        "music/page-07.txt",
        &music.root,
        [0, 1],
        || run.music.forward(music.address, &song).len(),
    );
    trial.step("find-band");
    let band = child(&town.root, &town_directory, "music");
    let band_page = run.open(
        &mut account,
        prompt.as_mut(),
        "town/music/page-07.txt",
        &town.root,
        [2, 0],
        || {
            let directory = run.town.forward(town.address, &band);
            let band_page = child(&band, &directory, "page-07.txt");
            run.town.forward(town.address, &band_page);
            band_page
        },
    );
    let archive = child(&town.root, &town_directory, "archive");
    let listing = account.run(&["ls", "town/archive"]);
    let directory = run.town.forward(town.address, &archive);
    assert_eq!(
        listing.finish(),
        ("notes.txt\n".into(), format!("{DIRECT}\n"))
    );
    run.check(1, 0, "notes_listed");

    let mut publisher = Some(town.owner);
    if recovery {
        trial.step("outage");
        // Fail the final data part after a complete, verified prefix.
        let notes = child(&archive, &directory, "notes.txt");
        let bad = account.run(&["open", "town/archive/notes.txt"]);
        let raw = run.town.forward(town.address, &notes);
        let file = File::decode(
            &ObjectRef::public(notes.clone()),
            &raw,
            FormatPolicy::AllowDraft,
        )
        .unwrap();
        let [first, last] = file.parts() else {
            panic!("expected two data parts")
        };
        run.town.forward(town.address, first.child.cid());
        run.town
            .supply(last.child.cid(), b"corrupt-not-for-display");
        let failed_read = |read: Running, code, reason| {
            let (out, err) = read.finish_with(code);
            assert!(out.is_empty());
            assert_eq!(err, format!("{reason}\nEdition: {}\n{DIRECT}\n", town.root));
        };
        failed_read(
            bad,
            6,
            "Integrity failure: peer bytes did not match the CID; discarded. Check the source.",
        );
        run.check(
            3,
            0,
            json!({"failure": "integrity", "exit": 6, "root": town.root.to_text()}),
        );
        let mut source = publisher.take().unwrap();
        source.expect_reads(6);
        librarian.stop("share", source);
        run.local("town_stopped");
        let miss = account.run(&["open", "town/archive/notes.txt"]);
        run.town.unavailable(town.address, last.child.cid());
        failed_read(
            miss,
            4,
            "Unavailable from peers: unreachable. Ask for a fresh link to the same snapshot.",
        );
        run.check(
            1,
            0,
            json!({"failure": "unavailable", "exit": 4, "root": town.root.to_text()}),
        );
        let (status, details) = account.run(&["status", "--verbose"]).finish();
        assert!(details.contains("Reader slots: 2/8 occupied"));
        run.local(run.status(&status, Some(&town.root), &music.root, &notices));
        assert_eq!(
            account.run(&["ls"]).finish(),
            ("music\ntown\n".into(), String::new())
        );
        run.local(json!({"recovery": "unavailable"}));
        for cid in [&notes, first.child.cid()] {
            peer::assert_not_held(notices.address, cid);
        }
        trial.step("open-town");
        run.open(
            &mut account,
            prompt.as_mut(),
            "town/page-07.txt",
            &town.root,
            [0, 0],
            || {},
        );
        trial.step("open-music");
        run.open(
            &mut account,
            prompt.as_mut(),
            "music/page-07.txt",
            &music.root,
            [0, 0],
            || {},
        );
        trial.step("find-band");
    }

    if let Some(reader) = &mut prompt {
        check_relative_paths(&mut account, reader, &town.root, &run);
    } else {
        let miss = account.run(&["open", "town/archive/music/page-07.txt"]);
        let (out, err) = miss.finish_with(3);
        assert!(out.is_empty());
        assert_eq!(err, format!("{ABSENT}\nEdition: {}\n{CACHE}\n", town.root));
        run.local(json!({"failure": "wrong_root", "exit": 3, "root": town.root.to_text()}));
        assert_eq!(
            account.run(&["ls"]).finish(),
            ("music\ntown\n".into(), String::new())
        );
        run.local(json!({"recovery": "wrong_root"}));
        run.open(
            &mut account,
            None,
            "town/music/page-07.txt",
            &town.root,
            [0, 0],
            || {},
        );
    }

    for cid in [&town.root, &page, &band, &band_page, &archive] {
        peer::assert_not_held(notices.address, cid);
    }
    trial.step("leave-town");
    let left = if let Some(reader) = &mut prompt
        && !recovery
    {
        account.enter(reader, "leave");
        let (out, log) = reader.prompt();
        assert!(out.is_empty());
        log.strip_suffix(ROOT_PROMPT).unwrap().to_owned()
    } else {
        let (left, log) = account.run(&["leave", "town"]).finish();
        assert!(log.is_empty());
        if let Some(reader) = &mut prompt {
            assert_eq!(
                reader.prompt(),
                (
                    vec![],
                    format!("\nLeft town. Returned to /.\n{ROOT_PROMPT}")
                )
            );
        }
        left
    };
    assert!(left.starts_with("Left town. Reader closed."));
    assert!(left.contains("Readers: 1 joined (music). Still serving 1 snapshot"));
    assert!(left.contains("collective unshare notices."));
    run.local("left_town");
    trial.step("check-music");
    account
        .run(&["open", "town/page-07.txt"])
        .fails(1, "Not joined.");
    run.local(json!({"failure": "not_joined", "exit": 1}));
    assert_eq!(
        account.run(&["ls"]).finish(),
        ("music\n".into(), String::new())
    );
    run.local(json!({"recovery": "not_joined"}));
    if let Some(reader) = &mut prompt {
        run.open(
            &mut account,
            Some(reader),
            "music/page-07.txt",
            &music.root,
            [0, 0],
            || {},
        );
    }
    run.open(
        &mut account,
        None,
        "music/page-07.txt",
        &music.root,
        [0, 0],
        || {},
    );
    trial.step("check-notices");
    let (status, details) = account.run(&["status", "--verbose"]).finish();
    let cached = music_root_bytes + song_bytes;
    assert!(details.contains("Reader slots: 1/8 occupied"));
    assert!(details.contains(&format!("Cache: {cached} B used / {CACHE_LIMIT} B limit")));
    assert!(details.contains(&format!("music: {cached} B cached")));
    assert!(details.contains(&format!("Peer listener: {} | notices:", notices.address)));
    run.local(run.status(&status, None, &music.root, &notices));
    run.read_notices(&mut librarian, &notices);
    for cid in [&music.root, &song] {
        peer::assert_not_held(notices.address, cid);
    }
    trial.finish(None);

    account.stop_command();
    peer::assert_closed(notices.address);
    let (out, log) = notices.owner.finish();
    assert!(out.is_empty());
    run.check_log(&log);
    if let Some(reader) = prompt {
        assert!(reader.finish().0.is_empty());
        account.released_roles(&["reader", "share"]);
    } else {
        account.released("host");
    }
    account.stopped();
    run.town.expect_no_dials();
    run.music.expect_no_dials();
    if let Some(mut owner) = publisher {
        owner.expect_reads(4);
        librarian.stop("share", owner);
        peer::assert_closed(town.address);
    }
    music.owner.expect_reads(1 + usize::from(recovery));
    musician.stop("share", music.owner);
    peer::assert_closed(music.address);
}

#[test]
fn browsing_stays_reader_only_and_publisher_loss_does_not_delete_a_name() {
    let trial = Trial::new();
    let (mut librarian, mut serve, public) = publish(trial.account("s", Actor::Owner));
    let mut visitor = trial.account("v", Actor::Newcomer);
    visitor.install();
    let (root, address) = published_link(&public);
    // Keep the citation, but observe the single peer hop in this second visit.
    let observer = peer::Observer::bind();
    let link = visitor.copy_link(&observer.link(&root));
    let mut join = visitor.run(&["join", &link]);
    let top = observer.forward(address, &root);
    let (out, notice) = join.prompt();
    assert!(out.is_empty());
    assert!(notice.starts_with(&format!("Joined town at {root} (root verified).\n")));
    trial.requests(observer.take_requests(), 1);
    visitor.private_socket("reader");
    let (cold, details) = visitor.run(&["status", "--verbose"]).finish();
    check_reader(&cold, &details, &root, top.len(), &join);
    assert_eq!(visitor.run(&["status"]).finish(), (cold, String::new()));
    for args in [&["help"][..], &["help", "--verbose"]] {
        let (out, _) = visitor.run(args).finish();
        assert!(out.contains("Reading shares nothing and donates 0 B."));
        visitor.enter(&mut join, &args.join(" "));
        let (out, help) = join.prompt();
        assert!(out.is_empty() && help.contains("open town/page-07.txt"));
        trial.requests(observer.take_requests(), 0);
    }

    visitor.enter(&mut join, "ls town");
    let (out, log) = join.prompt();
    assert_eq!(out, b"archive/\npage-07.txt\n");
    assert_eq!(log, format!("{CACHE}\n{ROOT_PROMPT}"));
    trial.requests(observer.take_requests(), 0);
    visitor.enter(&mut join, "ls town/archive");
    let archive = child(&root, &top, "archive");
    let listing = observer.forward(address, &archive);
    let (out, log) = join.prompt();
    assert_eq!(out, b"other.txt\n");
    assert_eq!(log, format!("{DIRECT}\n{ROOT_PROMPT}"));
    trial.requests(observer.take_requests(), 1);

    let page = child(&root, &top, "page-07.txt");
    let bad = visitor.run(&["open", "town/page-07.txt"]);
    observer.supply(&page, b"corrupt");
    bad.fails(
        6,
        "Integrity failure: peer bytes did not match the CID; discarded.",
    );
    trial.requests(observer.take_requests(), 1);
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
    trial.verified(
        &out,
        &receipt,
        &format!("{verified}\n{DIRECT} | Standalone reader\n{ROOT_PROMPT}"),
    );
    trial.requests(observer.take_requests(), 1);
    visitor.enter(&mut join, "status --verbose");
    let (output, log) = join.prompt();
    let warm = String::from_utf8(output).unwrap();
    let details = log.strip_suffix(ROOT_PROMPT).unwrap();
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
    trial.verified(
        &out,
        &receipt,
        &format!("{verified}\n{CACHE} | Standalone reader\n{ROOT_PROMPT}"),
    );
    trial.requests(observer.take_requests(), 0);

    let miss = visitor.run(&["open", "town/archive/other.txt"]);
    observer.unavailable(address, &child(&archive, &listing, "other.txt"));
    miss.fails(4, &format!("Unavailable from peers: unreachable. Ask for a fresh link to the same snapshot.\nEdition: {root}\n{DIRECT}\n"));
    trial.requests(observer.take_requests(), 1);
    visitor
        .run(&["open", "town/archive/absent.txt"])
        .fails(3, &format!("No such name in the verified directory. List it with 'ls' and check spelling and case.\nEdition: {root}\n{CACHE}\n"));
    trial.requests(observer.take_requests(), 0);
    visitor.enter(&mut join, "ls town/archive");
    assert_eq!(join.prompt().0, b"other.txt\n");
    trial.requests(observer.take_requests(), 0);
    assert_eq!(visitor.run(&["status"]).finish().0, warm);
    observer.expect_no_dials();

    visitor.enter(&mut join, "leave town");
    let (out, log) = join.finish();
    assert!(out.is_empty() && log.contains("Left town."), "{log}");
    visitor.released("reader");
    visitor
        .run(&["open", "town/page-07.txt"])
        .fails(1, "Not joined.");
    trial.requests(observer.take_requests(), 0);
    trial.finish(Some("browse_steps"));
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
    assert_eq!(log, format!("{details}{ROOT_PROMPT}"));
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

struct Account<'a> {
    home: PathBuf,
    trial: Option<(&'a Trial, Actor)>,
}

struct Share {
    owner: Running,
    link: String,
    root: Cid,
    address: SocketAddr,
}

impl Account<'_> {
    fn new(label: &str) -> Self {
        // Keep even the macOS temporary path plus /c/reader/control.sock short.
        let home = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("cw{}-{label}", process::id()));
        fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
        assert_entries(&home, &[]);
        Self { home, trial: None }
    }

    fn install(&mut self) {
        let id = if matches!(self.trial, Some((_, Actor::Owner))) {
            "owner-install"
        } else {
            "install"
        };
        self.record(
            id,
            Action::Install {
                target: "collective".into(),
            },
        );
        assert_entries(&self.home, &[]);
        let _guard = SPAWN_LOCK.lock().unwrap();
        fs::copy(
            env!("CARGO_BIN_EXE_collective"),
            self.home.join("collective"),
        )
        .unwrap();
    }

    fn review_files(&mut self, name: &str, files: &[(&str, &[u8])]) -> (Running, String) {
        for (path, bytes) in files {
            let file = self.home.join(name).join(path);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, bytes).unwrap();
        }
        let mut offer = self.run(&["share", name]);
        let review = read_through(&mut offer.stderr, "[y/N] ");
        for (path, bytes) in files {
            assert!(review.contains(&format!("{path} ({} B)", bytes.len())));
        }
        assert!(review.contains("Anyone on this machine") && review.contains("collective unshare"));
        assert!(!review.contains("collective://") && read_available(&mut offer.stdout).is_empty());
        assert_eq!(peer::network_sockets(offer.child.id()), 0);
        (offer, review)
    }

    fn share(&mut self, name: &str, files: &[(&str, &[u8])], host: Option<Running>) -> Share {
        let (mut offer, review) = self.review_files(name, files);
        if let Some(host) = &host {
            assert_eq!(peer::network_sockets(host.child.id()), 0);
            assert!(review.contains("Closing this tab will NOT stop sharing."));
            assert!(review.contains("foreground host exits?"));
        } else {
            assert!(review.contains("Ctrl-C here or this terminal closes?"));
        }
        self.enter(&mut offer, "y");
        let (owner, link) = if let Some(host) = host {
            let (out, notice) = offer.finish();
            assert_eq!(
                notice,
                format!(
                    "Serving {name}. No live updates. To withdraw: collective unshare {name}\n"
                )
            );
            assert_eq!(peer::network_sockets(host.child.id()), 1);
            (host, out.strip_suffix('\n').unwrap().to_owned())
        } else {
            let link = offer.link(name);
            (offer, link)
        };
        let (root, address) = named_publication(name, &link);
        assert!(review.contains(&format!("Root: {root}\n")));
        Share {
            owner,
            link,
            root,
            address,
        }
    }

    fn join_observed(
        &mut self,
        attached: bool,
        prompt: &mut Option<Running>,
        name: &str,
        public: &str,
        route: &peer::Observer,
    ) -> (Vec<u8>, String) {
        let (root, address) = named_publication(name, public);
        let link = self.copy_link(&route.named_link(name, &root));
        let mut client = if let Some(mut reader) = prompt.take() {
            self.enter(&mut reader, &format!("join {link}"));
            reader
        } else {
            self.run(&["join", &link])
        };
        let directory = route.forward(address, &root);
        let notice = if attached {
            let (out, notice) = client.finish();
            assert!(out.is_empty());
            notice
        } else {
            let (out, notice) = client.prompt();
            assert!(out.is_empty());
            *prompt = Some(client);
            notice
        };
        assert!(notice.starts_with(&format!("Joined {name} at {root} (root verified).\n")));
        assert!(!notice.contains("collective://"));
        (directory, notice)
    }

    fn run(&mut self, args: &[&str]) -> Running {
        let (stdout, out) = capture();
        let (stderr, err) = capture();
        if self.trial.is_some() {
            let mut argv = vec!["collective".into()];
            argv.extend(args.iter().map(|arg| self.argument(arg)));
            self.record(args[0], Action::CliCommand { argv });
        }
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
        if matches!(line, "y" | "n") {
            self.record(
                if line == "y" {
                    "confirm-share"
                } else {
                    "decline-share"
                },
                Action::PromptResponse {
                    prompt: "share".into(),
                    answer: line.into(),
                },
            );
        } else if self.trial.is_some() {
            let argv: Vec<_> = line
                .split_ascii_whitespace()
                .map(|arg| self.argument(arg))
                .collect();
            let id = argv[0].clone();
            let action = if id == "open" {
                Action::OpenAndVerify { argv }
            } else {
                Action::CliCommand { argv }
            };
            self.record(&id, action);
        }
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
        self.released_roles(&[role]);
    }

    fn released_roles(&self, roles: &[&str]) {
        let dir = self.home.join("c");
        assert_entries(&dir, roles);
        for role in roles {
            assert_entries(&dir.join(role), &[]);
        }
        for path in roles.iter().map(|role| dir.join(role)).chain([dir.clone()]) {
            let mut probe = lease::Lease::new(fs::File::open(path).unwrap());
            assert!(probe.try_lock().unwrap(), "IPC lease still held");
            probe.release().unwrap();
        }
    }

    fn stop_command(&mut self) {
        let (result, log) = self.run(&["stop"]).finish();
        assert_eq!(result, STOPPED);
        assert!(log.is_empty());
    }

    fn host(&mut self) -> Running {
        let mut host = self.run(&["host"]);
        let start = read_through(&mut host.stderr, "Serving: nothing\n");
        assert!(start.contains("Foreground host running."));
        assert!(start.contains("Donated: 0 B | Announcing: no"));
        assert!(start.contains("Peer listener: none"));
        assert!(read_available(&mut host.stdout).is_empty());
        self.idle(&host);
        host
    }

    fn idle(&mut self, host: &Running) {
        self.private_socket("host");
        let (status, details) = self.run(&["status", "--verbose"]).finish();
        assert!(status.starts_with("Owner: Foreground host (idle) | Readers: 0 joined\n"));
        assert!(status.contains("Peer listener: none | Serving: nothing"));
        assert!(status.contains("Donated: 0 B"));
        assert!(status.contains("Announcing: no"));
        assert!(details.contains("Cache: 0 B used /"));
        assert_eq!(peer::network_sockets(host.child.id()), 0);
    }

    fn stopped(&mut self) {
        let (status, details) = self.run(&["status", "--verbose"]).finish();
        assert_eq!(
            status,
            format!(
                "{STOPPED}DRAFT PUBLIC | Offline copies: none | Donated: 0 B | Announcing: no\n"
            )
        );
        assert!(details.contains("Reader slots: 0/8 occupied"));
        assert!(details.contains("Cache: 0 B used /"));
    }

    fn stop(&mut self, role: &str, owner: Running) {
        self.private_socket(role);
        self.stop_command();
        let (extra, log) = owner.finish();
        assert!(extra.is_empty(), "{extra}");
        assert!(!log.contains("Peer read:"), "{log}");
        let ended = match role {
            "host" => "Foreground host ended. Its readers and shares are closed.",
            "reader" => "Standalone reader ended.",
            "share" => "Standalone share ended. Others may still have copies.",
            _ => panic!("unknown owner role"),
        };
        assert_eq!(log.lines().last(), Some(ended));
        self.released(role);
    }

    fn uninstall(mut self, role: &str) {
        // Check before any no-op stop or test-directory cleanup can hide a leak.
        self.released(role);
        self.stop_command();
        self.stop_command();
        self.stopped();
        fs::remove_file(self.home.join("collective")).unwrap();
        self.released(role);
        // Include hidden files and startup entries anywhere in the isolated home.
        if role == "share" || matches!(self.trial, Some((_, Actor::Owner))) {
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

impl Drop for Account<'_> {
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
    fn link(&mut self, name: &str) -> String {
        let line = read_through(&mut self.stdout, "\n");
        assert_eq!(peer::network_sockets(self.child.id()), 1);
        assert_eq!(
            read_available(&mut self.stderr),
            format!("Serving {name}. No live updates. To withdraw: collective unshare {name}\n")
                .as_bytes()
        );
        line.strip_suffix('\n').unwrap().to_owned()
    }

    fn crash(mut self) {
        crash::for_recovery(&mut self.child);
    }

    fn reads(&mut self) -> usize {
        // The publisher logs before replying, and the prompt follows the reply.
        let log = String::from_utf8(read_available(&mut self.stderr)).unwrap();
        log.matches("Peer read:").count()
    }

    fn expect_reads(&mut self, expected: usize) {
        assert_eq!(self.reads(), expected);
    }

    fn prompt(&mut self) -> (Vec<u8>, String) {
        self.prompt_at(ROOT_PROMPT)
    }

    fn prompt_at(&mut self, prompt: &str) -> (Vec<u8>, String) {
        let log = read_through(&mut self.stderr, prompt);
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

    #[track_caller]
    fn verified(mut self, path: &str, root: &Cid, expected: &[u8], source: &str, mode: &str) {
        // Binary files may exceed the capture socket's buffer. Drain before waiting.
        let mut bytes = vec![0; expected.len()];
        self.stdout.read_exact(&mut bytes).unwrap();
        assert!(bytes == expected, "wrong contents for {path} at {root}");
        let (out, receipt) = self.finish();
        assert!(out.is_empty(), "extra output for {path} at {root}");
        assert_eq!(
            receipt,
            format!(
                "VERIFIED {path} against {root} ({} B)\n{source} | {mode}\n",
                expected.len()
            )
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
            n != 0 && start.elapsed() < WAIT && bytes.len() + n <= 16 * 1024,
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
