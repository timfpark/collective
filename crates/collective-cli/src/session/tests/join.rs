//! Independent public HTTP publisher and separate client/owner processes.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::Mutex;

use collective_fs::draft::directory::{
    Directory, DirectoryEntry, EntryKind, MAX_ENTRIES, MAX_NAME_BYTES,
};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_fs::draft::{FS_NAMESPACE_UUID, encode_entity};
use collective_host::{OP_GET_OBJECT, decode_get_object_request};
use collective_http::{LoopbackTcpListener, serve_connection};
use collective_object::{
    CompressionCodec, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectRef, SerializationCodec,
    WriteEncryption, encode_envelope, encode_object_with_serialization, verify_and_decode_envelope,
};
use collective_runtime::{BoxFuture, CancellationToken, Semaphore};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, StreamListener, TransportError,
};
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::*;
use crate::control::Attachment;

pub(super) const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const LOCAL: &str = "Local cache; 0 peer requests";
const DIRECT: &str = "Network: Direct (loopback only; not anonymous)";
const ROOT_NAMES: &str = "archive/\npage-07.txt\nshelves/\n";
pub(super) const ARCHIVE_NAMES: &str = ".index\nA-2.txt\nempty/\nother.txt\n";
pub(super) type Objects = BTreeMap<Cid, Bytes>;

pub(super) fn snapshot() -> (Cid, Objects) {
    let (root, objects) = build_snapshot(
        &[
            SnapshotEntry::File {
                path: "archive/other.txt",
                bytes: b"unrelated",
            },
            SnapshotEntry::Directory {
                path: "archive/empty",
            },
            SnapshotEntry::File {
                path: "archive/A-2.txt",
                bytes: b"a second book",
            },
            SnapshotEntry::File {
                path: "archive/.index",
                bytes: b"not directory metadata",
            },
            SnapshotEntry::File {
                path: "page-07.txt",
                bytes: b"1890\n",
            },
            SnapshotEntry::File {
                path: "shelves/unrelated.txt",
                bytes: b"another subtree",
            },
        ],
        SnapshotLimits {
            max_entries: 8,
            max_content_bytes: 128,
        },
        DRAFT,
    )
    .unwrap()
    .into_parts();
    (
        root.cid().clone(),
        objects
            .into_iter()
            .map(|object| {
                let (cid, bytes) = object.into_parts();
                (cid, bytes.into())
            })
            .collect(),
    )
}

pub(super) fn child(objects: &Objects, parent: &Cid, name: &str) -> Cid {
    Directory::decode(&ObjectRef::public(parent.clone()), &objects[parent], DRAFT)
        .unwrap()
        .lookup(name)
        .unwrap()
        .unwrap()
        .child
        .cid()
        .clone()
}

struct Publisher {
    objects: Objects,
    requests: Mutex<Vec<Cid>>,
}

impl PeerHandler for Publisher {
    fn handle_request<'a>(
        &'a self,
        _: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            assert_eq!(op, OP_GET_OBJECT);
            let cid = decode_get_object_request(&payload).unwrap().into_cid();
            self.requests.lock().unwrap().push(cid.clone());
            self.objects
                .get(&cid)
                .cloned()
                .ok_or(TransportError::NotFound)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("reader must not open a bulk stream")
    }
}

pub(super) async fn publish(
    objects: Objects,
    clients: impl FnOnce(SocketAddr) + Send + 'static,
) -> (usize, Vec<Cid>) {
    let listener = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
        .await
        .unwrap();
    let address = listener.local_addr();
    let publisher = Publisher {
        objects,
        requests: Mutex::default(),
    };
    let clock = TokioClock::new();
    let connections = Semaphore::new(8);
    let cancel = CancellationToken::new();
    let mut serving = FuturesUnordered::new();
    let mut calls = tokio::task::spawn_blocking(move || clients(address));
    let mut dials = 0;
    loop {
        tokio::select! {
            result = &mut calls => {
                result.unwrap();
                break;
            }
            stream = listener.accept(cancel.clone()) => {
                dials += 1;
                serving.push(serve_connection(
                    stream.unwrap().unwrap(), &publisher, &clock, &connections, &cancel,
                ));
            }
            Some(result) = serving.next(), if !serving.is_empty() => {
                assert!(matches!(result, Ok(()) | Err(TransportError::NotFound)));
            }
        }
    }
    drop(serving);
    (dials, publisher.requests.into_inner().unwrap())
}

pub(super) fn join(root: &Cid, name: &str, peer: SocketAddr) -> String {
    format!(
        "join {}",
        PublicLink::new(root.clone(), name, peer).unwrap()
    )
}

impl Running {
    pub(super) fn prompt(&mut self) -> String {
        self.notice(b"reader> ")
    }

    pub(super) fn enter(&mut self, command: &str) {
        let input = self.0.as_mut().unwrap().stdin.as_mut().unwrap();
        input.write_all(format!("{command}\n").as_bytes()).unwrap();
    }

    pub(super) fn at_prompt(&mut self, command: &str) -> String {
        self.enter(command);
        self.prompt()
    }
}

impl PrivateDir {
    fn listing(&self, command: &str, names: &str, source: &str) {
        let (out, notice) = self.spawn(command).finish(0);
        assert_eq!(out, names);
        assert!(
            notice.contains(&format!("DRAFT PUBLIC | {source}")),
            "{notice}"
        );
        assert_eq!(
            notice.contains("Verified empty directory."),
            names.is_empty()
        );
    }
}

fn check_notice(notice: &str, root: &Cid, attached: bool, serving: bool) {
    for required in [
        "DRAFT PUBLIC",
        "Direct (loopback only; not anonymous)",
        "Donated: 0 B",
        if attached {
            "Foreground host keeps this reader until 'collective leave town' or host exit."
        } else {
            "Standalone reader. To close it: 'leave town'."
        },
    ] {
        assert!(notice.contains(required), "{notice}");
    }
    assert!(notice.starts_with(&format!("Joined town at {root} (root verified)")));
    let prefix = if attached { "collective " } else { "" };
    assert!(notice.contains(&format!("Try: {prefix}open town/page-07.txt")));
    assert_eq!(notice.contains("\n[/] reader> "), !attached);
    assert_eq!(notice.contains("'help'"), !attached);
    if serving {
        check_existing_share(notice, attached);
    } else {
        assert!(!notice.contains("confirmed") && !notice.contains("unshare"));
    }
    assert_eq!(notice.contains("No listener. Sharing nothing."), !serving);
    for hidden in ["archive", "1890", "fixture", "127.0.0.1", "collective://"] {
        assert!(!notice.contains(hidden));
    }
}

pub(super) fn check_existing_share(notice: &str, attached: bool) {
    let (owner, prefix) = if attached {
        ("the same foreground host", "collective ")
    } else {
        ("'collective share' in another terminal", "")
    };
    for field in [
        "Separate confirmed share for anyone on this machine.",
        &format!("It may differ; check '{prefix}status'."),
        &format!("Share owner: {owner}."),
        "Leaving does not withdraw it.",
        "Ends on owner exit or 'collective unshare' in a shell",
    ] {
        assert!(notice.contains(field), "{notice}");
    }
    assert!(!notice.contains("Peer listener: none") && !notice.contains("Serving: 1 snapshot"));
}

#[tokio::test]
async fn standalone_prompt_and_shell_dispatch_on_the_same_verified_reader() {
    let (root, objects) = snapshot();
    let root_bytes = objects[&root].len();
    let expected = vec![root.clone(), child(&objects, &root, "page-07.txt")];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        check_notice(&reader.prompt(), &root, false, false);
        let status = dir.ok("status");
        for field in [
            "Standalone reader",
            &format!("Joined town at {root}"),
            "Network: Direct (loopback only; not anonymous)",
            "Peer listener: none | Serving: nothing",
        ] {
            assert!(status.contains(field), "{status}");
        }
        assert!(dir.cache_report().contains(&format!("{root_bytes} B used / {STORE_BYTES} B limit")));
        assert!(!status.contains("page-07"));
        let (out, error) = dir.spawn(&join(&root, "Town", peer)).finish(1);
        assert!(out.is_empty() && error.contains("join <link>") && error.contains("reader>"));
        dir.listing("ls town", ROOT_NAMES, LOCAL);
        let (_, failure) = dir.spawn("open town/no.txt").finish(3);
        let input = reader.0.as_mut().unwrap().stdin.as_mut().unwrap();
        input
            .write_all(b"status\nopen town/no.txt\nleave not-for-display\nleave\nhelp \xffnot-for-display\n")
            .unwrap();
        input.write_all(&[b'x'; 5000]).unwrap();
        input
            .write_all(b"leave town\nopen town/page-07.txt\nleave town\n")
            .unwrap();
        let (out, log) = reader.finish(0);
        assert_eq!(out, format!("{status}1890\n"));
        assert!(log.contains("Left town. Reader closed. No sessions running."));
        assert!(log.contains(&format!("{} (exit 3)", failure.lines().next().unwrap())), "{log}");
        assert!(log.contains("Not joined") && log.contains("exit 1"));
        assert_eq!(log.matches("exit 2").count(), 3);
        assert_eq!(log.matches("Invalid reader input").count(), 2);
        assert!(dir.ok("status").starts_with("Stopped."));
        assert!(
            fs::read_dir(dir.0.join("a/reader"))
                .unwrap()
                .next()
                .is_none()
        );
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn prompt_help_and_usage_are_local_and_recoverable() {
    let (root, objects) = snapshot();
    let expected = vec![root.clone(), child(&objects, &root, "page-07.txt")];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let (share, _) = dir.share();
        dir.wait_status("Serving: 1 snapshot");
        let mut reader = dir.spawn(&join(&root, "books", peer));
        let notice = reader.prompt();
        assert!(notice.contains("'help'") && notice.contains("Try: open books/page-07.txt"));
        let before = dir.ok("status");
        let help = reader.at_prompt("help");
        for hint in [
            "join --as <alias> <link>",
            "rename <old> <new>",
            "ls [path]",
            "ls books",
            "cd books",
            "cd /",
            "open <path>",
            "open books/page-07.txt",
            "status",
            "leave books",
            "Ctrl-D",
            "help",
            "--verbose",
        ] {
            assert!(help.contains(hint), "missing {hint:?} in {help}");
        }
        assert!(!help.contains("exit 2"));
        let expanded = reader.at_prompt("help --verbose");
        assert!(expanded.contains("shell") && expanded.contains("collective unshare"));
        assert!(expanded.contains("collective stop"));
        for (command, hint) in [
            ("join --as", "Usage: join"),
            ("join --as books", "Usage: join"),
            ("join --as ../books not-for-display", "Invalid reader alias"),
            (
                "join --as books collective://private/not-for-display",
                "Invalid link",
            ),
            ("rename books", "Usage: rename"),
            ("rename books not-for-display extra", "Usage: rename"),
            ("rename books CON", "Invalid reader alias"),
            ("rename ../not-for-display books", "Invalid reader alias"),
            ("open", "Usage: open <path>"),
            ("cd", "Usage: cd <directory>"),
            ("cd books not-for-display", "Usage: cd <directory>"),
            ("not-for-display collective://private", "help"),
            ("leave", "leave books"),
            ("ls archive not-for-display", "Usage: ls [path]"),
            ("open page-07.txt not-for-display", "Usage: open <path>"),
            ("leave books not-for-display", "Usage: leave <alias>"),
            ("status not-for-display", "Usage: status"),
            ("help not-for-display", "Usage: help"),
            ("open ../not-for-display", "unsafe path"),
            ("open --verbose --verbose", "once"),
            ("open --verbose ../not-for-display", "unsafe path"),
            ("leave ../not-for-display", "Invalid reader alias"),
            ("help not-for-display extra --tor-only", "Tor-only"),
        ] {
            let error = reader.at_prompt(command);
            assert!(error.contains(hint) && error.contains("exit 2"), "{error}");
            assert!(!error.contains("not-for-display") && !error.contains("collective://"));
        }
        let extra = format!(
            "join --verbose --as other {} not-for-display",
            PublicLink::new(root.clone(), "books", peer).unwrap()
        );
        let error = reader.at_prompt(&extra);
        assert!(error.contains("exit 2") && !error.contains("not-for-display"));
        assert_eq!(dir.ok("status"), before);
        assert_eq!(reader.at_prompt("ls"), "[/] reader> ");
        assert!(reader.at_prompt("open page-07.txt").contains("exit 2"));
        assert!(reader.at_prompt("cd books").ends_with("[/books] reader> "));
        let help = reader.at_prompt("help");
        assert!(help.contains("relative to /books") && help.contains("leave [alias]"));
        let listing = reader.at_prompt("ls --verbose");
        assert!(listing.contains(LOCAL) && listing.contains("without opening children"));
        let receipt = reader.at_prompt("open --verbose page-07.txt");
        assert!(receipt.contains(DIRECT) && receipt.contains("VERIFIED books/page-07.txt"));
        assert!(receipt.contains("Checked raw bytes"));
        drop(reader.0.as_mut().unwrap().stdin.take());
        assert_eq!(reader.finish(0).0, format!("books\n{ROOT_NAMES}1890\n"));
        dir.ok("stop");
        share.after_link(0);
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn attached_join_returns_to_the_shell_and_does_not_replace_a_share_or_reader() {
    let (root, objects) = snapshot();
    let expected = vec![
        root.clone(),
        child(&objects, &root, "page-07.txt"),
        root.clone(),
    ];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        let (_, mut connection) = dir.start_listener();
        let (out, notice) = dir
            .spawn(&format!("--verbose {}", join(&root, "town", peer)))
            .finish(0);
        assert!(out.is_empty());
        check_notice(&notice, &root, true, true);
        assert!(notice.contains("Checked the root CID") && notice.contains("never served"));
        let cold = dir.ok("status");
        let again = join(&root, "town", peer);
        dir.spawn(&format!("{again}&net=tor")).finish(2);
        dir.spawn_with_policy(&again, true).finish(2);
        let (out, notice) = dir.spawn(&join(&root, "other", peer)).finish(0);
        assert!(out.is_empty() && notice.contains(&format!("Already joined town at {root}")));
        assert_eq!(dir.ok("status"), cold);
        assert!(dir.spawn("ls other").finish(1).1.contains("Not joined"));
        dir.listing("ls town", ROOT_NAMES, LOCAL);
        assert_eq!(dir.spawn("open town/page-07.txt").finish(0).0, "1890\n");
        let status = dir.ok("status");
        assert!(status.contains(ONE_READER) && status.contains("never served"));
        assert!(
            status.contains("Serving: 1 snapshot until 'collective unshare' or the host exits.")
        );
        dir.ok("leave town");
        let status = dir.ok("status");
        assert!(status.contains(NO_READERS) && status.contains("Serving: 1 snapshot"));
        assert!(!status.contains("town") && !status.contains(&root.to_text()));
        dir.spawn(&again).finish(0);
        assert_eq!(dir.ok("status"), cold);
        dir.ok("stop");
        assert_eq!(connection.read(&mut [0]).unwrap(), 0);
        let (stdout, log) = host.finish(0);
        assert!(stdout.is_empty());
        assert!(log.contains("Reader joined: root verified"));
        for hidden in ["town", "page-07", &root.to_text(), "reader>"] {
            assert!(!log.contains(hidden));
        }
        assert!(dir.spawn("ls town").finish(1).1.contains("Not joined"));
        assert!(fs::read_dir(dir.0.join("a/host")).unwrap().next().is_none());
    })
    .await;
    assert_eq!(recorded, (2, expected));
}

#[tokio::test]
async fn joining_does_not_confirm_a_pending_share_or_treat_a_lost_owner_as_absent() {
    let (root, objects) = snapshot();
    let expected = vec![root.clone(); 2];
    let recorded = publish(objects, move |peer| {
        let command = join(&root, "town", peer);
        for attached in [false, true] {
            let dir = PrivateDir::new();
            let host = attached.then(|| dir.spawn("host"));
            if attached {
                dir.wait_status("Foreground host");
            }
            fs::create_dir(dir.0.join("not-for-display")).unwrap();
            let mut offer = dir.spawn("share not-for-display");
            offer.notice(b"[y/N] ");
            let mut client = dir.spawn(&command);
            drop(client.0.as_mut().unwrap().stdin.take());
            let (out, notice) = client.finish(0);
            assert!(out.is_empty());
            assert!(notice.contains("Donated: 0 B") && notice.contains("root verified"));
            for report in [notice, dir.ok("status")] {
                assert!(
                    report.contains("Peer listener: none | Serving: pending (separate 'share'")
                );
                assert!(!report.contains("confirmed") && !report.contains("Serving: nothing"));
            }

            // An abrupt owner exit leaves a stale control socket, not proof of absence.
            offer.crash();
            if let Some(host) = host {
                host.crash();
            }
            let role = if attached { "host" } else { "share" };
            assert!(dir.0.join("a").join(role).join("control.sock").exists());
            for probe in ["status", "share town", "serve town", "unshare", "unserve"] {
                unknown(dir.spawn(probe));
            }
            unknown(dir.spawn(&command));
        }
    })
    .await;
    assert_eq!(recorded, (2, expected));
}

#[tokio::test]
async fn an_empty_root_does_not_invent_a_file_suggestion() {
    let snapshot = build_snapshot(
        &[],
        SnapshotLimits {
            max_entries: 0,
            max_content_bytes: 0,
        },
        DRAFT,
    )
    .unwrap();
    let bytes = snapshot.objects()[0].raw_bytes();
    let root = Cid::from_draft_sha512(bytes);
    let objects = Objects::from([(root.clone(), Bytes::copy_from_slice(bytes))]);
    let expected = root.clone();
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut client = dir.spawn(&join(&root, "empty", peer));
        let notice = client.prompt();
        assert!(notice.contains(&format!("Joined empty at {root} (root verified)")));
        assert!(notice.contains("'help'") && !notice.contains("Try:"));
        let help = client.at_prompt("help");
        assert!(help.contains("ls empty") && help.contains("leave empty"));
        assert!(help.contains("open empty/<path>") && !help.contains("Try:"));
        assert!(
            dir.ok("status")
                .contains(&format!("Joined empty at {root}"))
        );
        dir.listing("ls empty", "", LOCAL);
        drop(client.0.as_mut().unwrap().stdin.take());
        assert!(client.finish(0).0.is_empty());
    })
    .await;
    assert_eq!(recorded, (1, vec![expected]));
}

#[tokio::test]
async fn prompt_and_shell_list_only_requested_directories_and_reuse_their_metadata() {
    let (root, objects) = snapshot();
    let archive = child(&objects, &root, "archive");
    let empty = child(&objects, &archive, "empty");
    let expected = vec![root.clone(), archive, empty];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        reader.prompt();
        for (command, code, reason) in [
            ("ls archive", 1, "Not joined"),
            ("ls unknown/shelves", 1, "Not joined"),
            ("ls town/shelves/../not-for-display", 2, "unsafe path"),
            ("ls town/Archive", 3, "No such name"),
            ("ls town/page-07.txt", 3, "Not a directory"),
            ("ls town/page-07.txt/child", 3, "Not a directory"),
        ] {
            let (out, error) = dir.spawn(command).finish(code);
            assert!(out.is_empty() && error.contains(reason), "{error}");
        }
        dir.spawn_with_policy("ls town/shelves", true).finish(2);
        assert!(reader.at_prompt("ls archive").contains("Not joined"));
        assert!(reader.at_prompt("ls town/archive").contains(DIRECT));
        assert!(reader.at_prompt("cd town").ends_with("[/town] reader> "));
        assert!(reader.at_prompt("ls").contains(LOCAL));
        assert!(reader.at_prompt("ls archive").contains(LOCAL));
        assert!(
            reader
                .at_prompt("ls page-07.txt")
                .contains("Not a directory")
        );
        dir.listing("ls town/archive", ARCHIVE_NAMES, LOCAL);
        dir.listing("ls town/archive/empty", "", DIRECT);
        dir.listing("ls town/archive/empty", "", LOCAL);
        let input = reader.0.as_mut().unwrap().stdin.as_mut().unwrap();
        input
            .write_all(b"ls town//archive\nls archive/missing\ncd /\nls town\nleave town\n")
            .unwrap();
        let (out, log) = reader.finish(0);
        assert_eq!(
            out,
            format!("{ARCHIVE_NAMES}{ROOT_NAMES}{ARCHIVE_NAMES}{ROOT_NAMES}")
        );
        assert!(log.contains("unsafe path") && log.contains("exit 2"));
        assert!(log.contains("No such name") && log.contains("exit 3"));
        assert!(log.contains(LOCAL));
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn explicit_prompt_paths_never_retry_under_a_child_named_like_the_reader() {
    let (root, objects) = snapshot();
    let archive = child(&objects, &root, "archive");
    let other = child(&objects, &archive, "other.txt");
    let expected = vec![root.clone(), archive, other];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "archive", peer));
        reader.prompt();
        for command in ["ls archive/empty", "open archive/other.txt"] {
            let error = reader.at_prompt(command);
            assert!(
                error.contains("No such name") && error.contains("exit 3"),
                "{error}"
            );
        }
        let input = reader.0.as_mut().unwrap().stdin.as_mut().unwrap();
        input
            .write_all(
                b"ls\nls archive\nls archive/archive\n\
                  open archive/archive/other.txt\nleave archive\n",
            )
            .unwrap();
        let (out, log) = reader.finish(0);
        assert_eq!(
            out,
            format!("archive\n{ROOT_NAMES}{ARCHIVE_NAMES}unrelated")
        );
        assert!(log.contains(&format!(
            "VERIFIED archive/archive/other.txt against {root}"
        )));
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn prompt_rejects_unsafe_paths_flags_and_pasted_links_without_peer_access() {
    let (root, objects) = snapshot();
    let expected = vec![root.clone()];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        reader.prompt();
        let link = PublicLink::new(root, "not-for-display", peer).unwrap();
        let invalid = [
            "ls --tor-only",
            "open --tor-only",
            "ls /archive",
            "cd /town",
            "cd C:archive",
            "cd town/.",
            "cd town/archive/",
            "cd town//archive",
            "cd town\\archive",
            "ls shelves/../not-for-display",
            "open shelves//not-for-display",
            "open archive/other.txt extra",
            &format!("ls {link}"),
            &format!("open {link}"),
            &format!("open {link} page-07.txt"),
        ];
        let input = reader.0.as_mut().unwrap().stdin.as_mut().unwrap();
        for command in invalid {
            writeln!(input, "{command}").unwrap();
        }
        writeln!(input, "leave town").unwrap();
        let (out, log) = reader.finish(0);
        assert!(out.is_empty());
        assert_eq!(log.matches("exit 2").count(), invalid.len(), "{log}");
        assert_eq!(log.matches("Tor-only").count(), 2, "{log}");
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn relative_paths_count_the_current_directory_but_not_the_alias() {
    use collective_fs::draft::{MAX_PATH_BYTES, MAX_PATH_COMPONENTS};

    let (root, objects) = snapshot();
    let expected = vec![root.clone(), child(&objects, &root, "archive")];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        reader.prompt();
        let here = "[/town/archive] reader> ";
        assert!(reader.at_prompt("cd town/archive").ends_with(here));
        let deep = format!("{}d", "d/".repeat(MAX_PATH_COMPONENTS - 2));
        let mut long = format!("{}/", "n".repeat(MAX_NAME_BYTES)).repeat(15);
        long.push_str(&"n".repeat(MAX_PATH_BYTES - "archive/".len() - long.len()));
        for verb in ["cd", "ls", "open"] {
            for valid in [&deep, &long] {
                let error = reader.at_prompt(&format!("{verb} {valid}"));
                assert!(error.contains("exit 3") && error.ends_with(here), "{error}");
            }
            for invalid in [
                "/",
                "/town",
                "..",
                "./empty",
                "a//b",
                "C:page",
                &format!("{deep}/d"),
                &format!("{long}n"),
            ] {
                if verb == "cd" && invalid == "/" {
                    continue;
                }
                let error = reader.at_prompt(&format!("{verb} {invalid}"));
                assert!(error.contains("exit 2") && error.ends_with(here), "{error}");
            }
        }
        assert_eq!(reader.at_prompt("cd /"), "[/] reader> ");
        dir.ok("leave town");
        assert!(reader.finish(0).0.is_empty());
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn the_largest_directory_listing_fits_one_attached_reply() {
    let names: Vec<_> = (0..MAX_ENTRIES)
        .map(|i| format!("{i:0MAX_NAME_BYTES$}"))
        .collect();
    let entries: Vec<_> = names
        .iter()
        .map(|path| SnapshotEntry::Directory { path })
        .collect();
    let snapshot = build_snapshot(
        &entries,
        SnapshotLimits {
            max_entries: MAX_ENTRIES,
            max_content_bytes: 0,
        },
        DRAFT,
    )
    .unwrap();
    let root = snapshot.root().cid().clone();
    let bytes = snapshot.objects().last().unwrap().raw_bytes();
    let objects = Objects::from([(root.clone(), Bytes::copy_from_slice(bytes))]);
    let expected = root.clone();
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        dir.spawn(&join(&root, "town", peer)).finish(0);
        let listing = Handle::current().block_on(async {
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            client
                .listing(READER_ACTION, b"ls town")
                .await
                .unwrap()
                .unwrap()
        });
        assert!(!listing.from_peer);
        assert_eq!(
            listing.lines,
            format!("{}/\n", names.join("/\n")).as_bytes()
        );
        dir.ok("stop");
        host.finish(0);
    })
    .await;
    assert_eq!(recorded, (1, vec![expected]));
}

#[tokio::test]
async fn eof_interrupt_and_stop_close_an_idle_prompt_without_another_line() {
    let (root, objects) = snapshot();
    let expected = vec![root.clone(); 3];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let (mut share, _) = dir.share();
        dir.wait_status("Serving: 1 snapshot");
        for end in ["eof", "interrupt", "stop"] {
            let command = join(&root, "town", peer);
            let mut reader = if end == "interrupt" {
                dir.spawn(&format!("--verbose {command}"))
            } else {
                dir.spawn(&command)
            };
            let notice = reader.prompt();
            check_notice(&notice, &root, false, true);
            assert_eq!(notice.contains("Checked the root CID"), end == "interrupt");
            match end {
                "eof" => drop(reader.0.as_mut().unwrap().stdin.take()),
                "interrupt" => reader.signal(Signal::INT),
                _ => assert!(dir.ok("stop").starts_with("Stopped.")),
            }
            let (out, log) = reader.finish(if end == "interrupt" { 130 } else { 0 });
            assert!(out.is_empty());
            if end != "stop" {
                assert!(log.contains(
                    "Standalone reader ended. Still serving 1 snapshot in the share terminal."
                ));
                assert!(log.contains("collective unshare"));
                assert_eq!(log.contains("Sessions discarded: 1"), end == "interrupt");
                assert!(!share.exited());
                let status = dir.ok("status");
                assert!(status.contains(NO_READERS) && status.contains("Serving: 1 snapshot"));
            }
        }
        share.after_link(0);
    })
    .await;
    assert_eq!(recorded, (3, expected));
}

#[tokio::test]
async fn reject_the_whole_link_and_both_processes_privacy_policy_before_dialing() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let peer = listener.local_addr().unwrap();
    let root = Cid::from_draft_sha256(b"town");
    let public = PublicLink::new(root, "town", peer).unwrap().to_string();
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        for input in [
            public.replace("town", "../not-for-display"),
            public.replace("public/", "envelope/"),
            public.replace("public/", "collection/"),
            public.replace("127.0.0.1", "localhost"),
            format!("{public}&peer=192.0.2.1:1"),
            format!("{public}&net=tor"),
            format!("{public}&key=not-for-display"),
            "not-for-display.collective-grant".into(),
            "not-for-display.collective-bundle".into(),
        ] {
            for command in [
                format!("join {input}"),
                format!("join --as books {input}"),
                format!("open {input} page"),
                format!("join --verbose {input}"),
                format!("open --verbose {input} page"),
            ] {
                let (out, err) = dir.spawn(&command).finish(2);
                assert!(out.is_empty() && err.contains("No connection attempted"));
            }
            if attached {
                let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
                let mut staged = client
                    .prepare(Role::Reader as u8, input.as_bytes())
                    .await
                    .unwrap();
                assert_eq!(
                    staged.proposal().await.unwrap(),
                    Err(Rejection::InvalidLink)
                );
                let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
                assert!(matches!(
                    client
                        .open(format!("{input} page").as_bytes())
                        .await
                        .unwrap(),
                    Err(Rejection::InvalidLink)
                ));
            }
        }
        dir.spawn(&format!("join {public} --tor-only")).finish(2);
        dir.spawn(&format!("join --verbose {public} --tor-only"))
            .finish(2);
        dir.spawn_with_policy(&format!("join {public}"), true)
            .finish(2);
        dir.spawn_with_policy(&format!("open {public} page"), true)
            .finish(2);
        dir.spawn(&format!("open {public} page --tor-only"))
            .finish(2);
        dir.spawn(&format!("open {public} dir/../page")).finish(2);
        if let Some(host) = host {
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            let mut staged = client
                .prepare(
                    Role::Reader as u8,
                    format!("--as ../bad {public}").as_bytes(),
                )
                .await
                .unwrap();
            assert_eq!(
                staged.proposal().await.unwrap(),
                Err(Rejection::InvalidAlias)
            );
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            assert!(matches!(
                client
                    .open(format!("{public} dir/../page").as_bytes())
                    .await
                    .unwrap(),
                Err(Rejection::InvalidPath)
            ));
            assert!(dir.ok("status").contains(NO_READERS));
            dir.ok("stop");
            host.finish(0);
        } else {
            assert!(!dir.0.join("a").exists());
        }
    }
    let dir = PrivateDir::new();
    let host = dir.spawn_with_policy("host", true);
    dir.wait_status("Foreground host");
    for command in [
        format!("join {public}"),
        format!("join --as books {public}"),
    ] {
        assert!(dir.spawn(&command).finish(2).1.contains("Tor-only"));
    }
    assert!(
        dir.spawn(&format!("open {public} page"))
            .finish(2)
            .1
            .contains("Tor-only")
    );
    assert!(dir.ok("status").contains(NO_READERS));
    dir.ok("stop");
    host.finish(0);
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn peer_disconnect_and_client_interruption_release_only_the_provisional_reader() {
    use tokio::time::timeout;

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let command = join(
        &Cid::from_draft_sha256(b"town"),
        "not-for-display",
        listener.local_addr().unwrap(),
    );
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let idle = dir.ok("status");
        let client = dir.spawn(&command);
        drop(timeout(WAIT, listener.accept()).await.unwrap().unwrap());
        let (out, error) = client.finish(4);
        assert!(out.is_empty() && error.contains("unreachable"), "{error}");
        assert_eq!(dir.ok("status"), idle);

        let client = dir.spawn(&command);
        let (connection, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        client.signal(Signal::INT);
        client.finish(130);
        dir.wait_status(&idle);
        drop(connection);
        if let Some(host) = host {
            dir.ok("stop");
            assert!(!host.finish(0).1.contains("Reader joined"));
        }
    }
}

fn bad_directories(root: &Cid, objects: &mut Objects) -> [(Cid, i32, &'static str); 6] {
    let envelope =
        verify_and_decode_envelope(root, &objects[root], &ObjectBounds::DRAFT_DEFAULT, DRAFT)
            .unwrap();
    let wrong_kind = child(objects, root, "page-07.txt");
    // A matching CID but an unsafe name after several valid entries.
    let mut unsafe_bytes = objects[&child(objects, root, "archive")].to_vec();
    let name = b"other.txt";
    let offset = unsafe_bytes
        .windows(name.len())
        .position(|s| s == name)
        .unwrap();
    unsafe_bytes[offset + 1] = 0x1b;
    let unsafe_name = Cid::from_draft_sha256(&unsafe_bytes);
    objects.insert(unsafe_name.clone(), unsafe_bytes.into());
    let (version, _, payload) = envelope.into_parts();
    let missing_links = encode_envelope(&ObjectEnvelope::new(version, vec![], payload).unwrap());
    let mismatch = Cid::from_draft_sha256(&missing_links);
    objects.insert(mismatch.clone(), missing_links.into());
    let (unsupported, bytes) = encode_object_with_serialization(
        &[],
        &[FS_NAMESPACE_UUID.as_slice(), b"\x09directory\x02"].concat(),
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        DRAFT,
    )
    .unwrap()
    .into_parts();
    objects.insert(unsupported.clone(), bytes.into());
    let corrupt = Cid::from_draft_sha256(b"expected different bytes");
    objects.insert(corrupt.clone(), Bytes::from_static(b"\xff"));
    [
        (corrupt, 6, "Integrity failure"),
        (wrong_kind, 7, "valid public directory"),
        (unsafe_name, 7, "valid public directory"),
        (mismatch, 7, "disagree with links"),
        (unsupported, 5, "cannot read this format"),
        (Cid::from_draft_sha256(b"absent"), 4, "not held"),
    ]
}

#[tokio::test]
async fn failed_listings_never_print_a_prefix_or_claim_a_name_is_absent() {
    let (root, mut objects) = snapshot();
    let cases = bad_directories(&root, &mut objects);
    let directory = Directory::new(
        cases
            .iter()
            .enumerate()
            .map(|(i, (cid, _, _))| DirectoryEntry {
                name: format!("d{i}"),
                kind: EntryKind::Directory,
                child: ObjectRef::public(cid.clone()),
            })
            .collect(),
    )
    .unwrap();
    let (root, bytes) = encode_entity(
        &directory,
        CompressionCodec::NONE,
        WriteEncryption::None,
        DRAFT,
    )
    .unwrap()
    .into_parts();
    objects.insert(root.clone(), bytes.into());
    let expected: Vec<_> = std::iter::once(root.clone())
        .chain(cases.iter().map(|(cid, _, _)| cid.clone()))
        .collect();
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        dir.spawn(&join(&root, "town", peer)).finish(0);
        for (i, (_, code, reason)) in cases.iter().enumerate() {
            let (out, error) = dir.spawn(&format!("ls town/d{i}")).finish(*code);
            assert!(out.is_empty() && error.contains(reason), "{error}");
            assert!(!error.contains("empty") && !error.contains("No such name"));
        }
        dir.listing("ls town", "d0/\nd1/\nd2/\nd3/\nd4/\nd5/\n", LOCAL);
        dir.ok("stop");
        let (out, log) = host.finish(0);
        assert!(out.is_empty() && !log.contains("town") && !log.contains("d0/"));
    })
    .await;
    assert_eq!(requests, expected);
}

#[tokio::test]
async fn failed_joins_never_bind_and_only_request_the_submitted_root() {
    let (root, mut objects) = snapshot();
    let cases = bad_directories(&root, &mut objects);
    let expected: Vec<_> = cases
        .iter()
        .map(|(cid, _, _)| cid.clone())
        .chain([root.clone()])
        .collect();
    let recorded = publish(objects, move |peer| {
        for attached in [false, true] {
            let dir = PrivateDir::new();
            let host = attached.then(|| dir.spawn("host"));
            if attached {
                dir.wait_status("Foreground host");
            }
            let idle = dir.ok("status");
            for (cid, code, message) in &cases {
                let (out, err) = dir.spawn(&join(cid, "not-for-display", peer)).finish(*code);
                assert!(out.is_empty() && err.contains(message), "{err}");
                assert!(
                    !err.contains("Joined")
                        && !err.contains("reader>")
                        && !err.contains(&cid.to_text())
                );
                assert_eq!(dir.ok("status"), idle);
            }
            let mut retry = dir.spawn(&join(&root, "town", peer));
            drop(retry.0.as_mut().unwrap().stdin.take());
            check_notice(&retry.finish(0).1, &root, attached, false);
            if let Some(host) = host {
                dir.ok("stop");
                host.finish(0);
            }
        }
    })
    .await;
    assert_eq!(
        recorded,
        (2 * expected.len(), [expected.clone(), expected].concat())
    );
}
