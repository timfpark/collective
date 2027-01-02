//! Real command stdout, control sockets and recorded loopback object requests.

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, File, FilePart};
use collective_fs::draft::{EncodeEntity, encode_entity};
use collective_object::{
    CompressionCodec, ObjectBounds, ObjectEnvelope, ObjectRef, WriteEncryption, encode_envelope,
    verify_and_decode_envelope,
};
use tokio::io::AsyncReadExt;
use tokio::time::timeout;

use super::join::{DRAFT, Objects, child, join, publish, snapshot};
use super::*;

pub(super) fn add(objects: &mut Objects, entity: &impl EncodeEntity) -> Cid {
    let (cid, bytes) = encode_entity(entity, CompressionCodec::NONE, WriteEncryption::None, DRAFT)
        .unwrap()
        .into_parts();
    objects.insert(cid.clone(), bytes.into());
    cid
}

pub(super) fn directory(objects: &mut Objects, entries: &[(&str, EntryKind, &Cid)]) -> Cid {
    let entries = entries
        .iter()
        .map(|&(name, kind, cid)| DirectoryEntry {
            name: name.into(),
            kind,
            child: ObjectRef::public(cid.clone()),
        })
        .collect();
    add(objects, &Directory::new(entries).unwrap())
}

fn part(cid: &Cid, length: usize) -> FilePart {
    FilePart {
        length: length as u64,
        child: ObjectRef::public(cid.clone()),
    }
}

fn verified(log: &str, root: &Cid, target: &str, length: usize, cached: bool) {
    assert!(log.contains("DRAFT PUBLIC"), "{log}");
    let notice = if cached {
        "Local cache; 0 peer requests"
    } else {
        "Network: Direct (loopback only; not anonymous)"
    };
    assert!(log.contains(notice), "{log}");
    assert!(
        log.contains(&format!("VERIFIED {target} against {root} ({length} B)")),
        "{log}"
    );
}

#[tokio::test]
async fn verbose_follows_the_calling_prompt_not_other_clients_or_qualified_filenames() {
    let mut objects = Objects::new();
    let file = add(&mut objects, &File::inline(b"\0\xff").unwrap());
    let root = directory(&mut objects, &[("--verbose", EntryKind::File, &file)]);
    let expected = vec![root.clone(), file];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&format!("{} --verbose", join(&root, "town", peer)));
        let joined = reader.prompt();
        assert!(
            joined.contains("Try: open town/--verbose") && joined.contains("Checked the root CID")
        );
        let receipt = reader.at_prompt("open town/--verbose");
        verified(&receipt, &root, "town/--verbose", 2, false);
        assert!(receipt.contains("Checked raw bytes"));

        let (out, log) = dir.spawn("open town/--verbose").finish_bytes(0);
        assert_eq!(out, b"\0\xff");
        verified(&log, &root, "town/--verbose", 2, true);
        assert!(!log.contains("Checked raw bytes"));
        let (names, log) = dir.spawn("ls --verbose town").finish(0);
        assert_eq!(names, "--verbose\n");
        assert!(log.contains("Entries: 1") && log.contains("0 peer requests"));
        let (out, log) = dir.spawn("stop --verbose").finish(0);
        assert!(out.starts_with("Stopped.") && log.contains("endpoints clear"));
        assert_eq!(reader.finish_bytes(0).0, b"\0\xff");
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn prompt_opens_relative_and_qualified_paths_against_the_same_edition() {
    let (root, objects) = snapshot();
    let page = child(&objects, &root, "page-07.txt");
    let archive = child(&objects, &root, "archive");
    let other = child(&objects, &archive, "other.txt");
    let expected = vec![root.clone(), page, archive, other];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        for alias in ["town", "arch"] {
            let mut reader = dir.spawn(&join(&root, alias, peer));
            reader.prompt();
            let (out, error) = dir.spawn("open archive/other.txt").finish(1);
            assert!(out.is_empty() && error.contains("Not joined"));
            for (path, len) in [("page-07.txt", 5), ("archive/other.txt", 9)] {
                let target = format!("{alias}/{path}");
                let cd = reader.at_prompt(&format!("cd {alias}"));
                assert!(cd.ends_with(&format!("[/{alias}] reader> ")));
                let first = reader.at_prompt(&format!("open {path}"));
                verified(&first, &root, &target, len, false);
                assert!(!first.contains("Checked raw bytes"));
                assert_eq!(reader.at_prompt("cd /"), "[/] reader> ");
                let cached = reader.at_prompt(&format!("open --verbose {target}"));
                verified(&cached, &root, &target, len, true);
                assert!(cached.contains("Checked raw bytes") && cached.contains("required links"));
            }
            drop(reader.0.as_mut().unwrap().stdin.take());
            assert_eq!(reader.finish_bytes(0).0, b"1890\n1890\nunrelatedunrelated");
        }
    })
    .await;
    assert_eq!(recorded, (2, [expected.clone(), expected].concat()));
}

#[tokio::test]
async fn prompt_and_shell_read_only_the_selected_path_and_reuse_it_offline() {
    let mut objects = Objects::new();
    let text = add(&mut objects, &File::inline(b"1890").unwrap());
    let empty = add(&mut objects, &File::inline(b"").unwrap());
    let block = vec![0xfe; 80 * 1024];
    let x = add(&mut objects, &Data::new(&block).unwrap());
    let y = add(&mut objects, &Data::new(b"\0\xff\n").unwrap());
    let binary = add(
        &mut objects,
        &File::from_parts(vec![
            part(&x, block.len()),
            part(&y, 3),
            part(&x, block.len()),
        ])
        .unwrap(),
    );
    let sibling = add(&mut objects, &File::inline(b"not requested").unwrap());
    let atlas = directory(&mut objects, &[]);
    let book = directory(
        &mut objects,
        &[
            ("page", EntryKind::File, &text),
            ("blank", EntryKind::File, &empty),
            ("scan", EntryKind::File, &binary),
            ("other", EntryKind::File, &sibling),
        ],
    );
    let root = directory(
        &mut objects,
        &[
            ("book", EntryKind::Directory, &book),
            ("atlas", EntryKind::Directory, &atlas),
        ],
    );
    let expected = vec![root.clone(), book, binary, x, y, text, empty];
    let bytes = [block.as_slice(), b"\0\xff\n", &block].concat();
    for attached in [true, false] {
        let dir = Arc::new(PrivateDir::new());
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let (send, receive) = std::sync::mpsc::channel();
        let client = dir.clone();
        let edition = root.clone();
        let scan = bytes.clone();
        let recorded = publish(objects.clone(), move |peer| {
            let mut reader = client.spawn(&join(&edition, "town", peer));
            if attached {
                reader.finish(0);
            } else {
                reader.prompt();
                send.send(reader).unwrap();
            }
            client.spawn("open wrong/book/scan").finish(1);
            client.spawn("open town/book/../scan").finish(2);
            client
                .spawn_with_policy("open town/book/scan", true)
                .finish(2);
            for (name, data) in [("scan", scan.as_slice()), ("page", b"1890"), ("blank", b"")] {
                let target = format!("town/book/{name}");
                let (out, log) = client.spawn(&format!("open {target}")).finish_bytes(0);
                assert_eq!(out, data);
                verified(&log, &edition, &target, data.len(), false);
            }
            let (out, log) = client
                .spawn("open --verbose town/book/scan")
                .finish_bytes(0);
            assert_eq!(out, scan);
            verified(&log, &edition, "town/book/scan", scan.len(), true);
            assert!(log.contains("Checked raw bytes"));
        })
        .await;
        assert_eq!(recorded, (1, expected.clone()));

        let (out, log) = dir.spawn("open town/book/scan").finish_bytes(0);
        assert_eq!(out, bytes);
        verified(&log, &root, "town/book/scan", bytes.len(), true);
        if let Some(host) = host {
            dir.ok("stop");
            let (out, log) = host.finish(0);
            assert!(out.is_empty());
            assert!(log.contains("File verified"));
            for hidden in ["town", "book", "scan", "1890", &root.to_text()] {
                assert!(!log.contains(hidden), "{log}");
            }
        } else {
            let mut reader = receive.recv().unwrap();
            reader
                .0
                .as_mut()
                .unwrap()
                .stdin
                .as_mut()
                .unwrap()
                .write_all(
                    b"open town/book/blank\nopen town/book/page\nopen town/book/scan\nleave town\n",
                )
                .unwrap();
            let (out, log) = reader.finish_bytes(0);
            assert_eq!(out, [b"1890".as_slice(), &bytes].concat());
            for (name, len) in [("blank", 0), ("page", 4), ("scan", bytes.len())] {
                verified(&log, &root, &format!("town/book/{name}"), len, true);
            }
        }
    }
}

#[tokio::test]
async fn one_shot_success_failure_and_interrupt_never_bind_or_replace_a_reader() {
    let mut objects = Objects::new();
    let old = add(&mut objects, &File::inline(b"joined").unwrap());
    let joined = directory(&mut objects, &[("page", EntryKind::File, &old)]);
    let new = add(&mut objects, &File::inline(b"once\0\xff").unwrap());
    let subtree = directory(&mut objects, &[("page", EntryKind::File, &new)]);
    let linked = directory(
        &mut objects,
        &[
            ("town", EntryKind::Directory, &subtree),
            ("page", EntryKind::File, &old),
        ],
    );
    for attached in [false, true] {
        let dir = Arc::new(PrivateDir::new());
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let (out, err) = dir.spawn("open town/page").finish(1);
        assert!(out.is_empty() && err.contains("Not joined"));
        assert!(err.contains("collective join") && err.contains("collective open"));
        let client = dir.clone();
        let original = joined.clone();
        let edition = linked.clone();
        let recorded = publish(objects.clone(), move |peer| {
            if attached {
                client.spawn(&join(&original, "town", peer)).finish(0);
            }
            let idle = client.ok("status");
            let link = PublicLink::new(edition.clone(), "town", peer).unwrap();
            client
                .spawn(&format!("open {link}&net=tor town/page"))
                .finish(2);
            for option in ["", "--verbose"] {
                let (out, log) = client
                    .spawn(&format!("open {option} {link} town/page"))
                    .finish_bytes(0);
                assert_eq!(out, b"once\0\xff");
                verified(&log, &edition, "town/page", out.len(), false);
                assert_eq!(log.contains("Checked raw bytes"), !option.is_empty());
                assert!(log.contains(if attached {
                    "Attached to host"
                } else {
                    "Standalone"
                }));
                assert_eq!(client.ok("status"), idle);
            }
            let (out, log) = client.spawn(&format!("open {link} missing")).finish(3);
            assert!(out.is_empty() && log.contains("No such name"));
            assert_eq!(client.ok("status"), idle);
            if attached {
                assert_eq!(client.spawn("open town/page").finish(0).0, "joined");
            }
        })
        .await;
        let mut expected = vec![
            linked.clone(),
            subtree.clone(),
            new.clone(),
            linked.clone(),
            subtree.clone(),
            new.clone(),
            linked.clone(),
        ];
        if attached {
            expected.insert(0, joined.clone());
            expected.push(old.clone());
        }
        assert_eq!(recorded, (3 + usize::from(attached), expected));

        let idle = dir.ok("status");
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let link = PublicLink::new(joined.clone(), "town", listener.local_addr().unwrap()).unwrap();
        let pending = dir.spawn(&format!("open {link} page"));
        let (mut connection, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        connection.read_u8().await.unwrap();
        pending.signal(Signal::INT);
        let (out, log) = pending.finish(130);
        assert!(out.is_empty() && log.contains("Interrupted"));
        timeout(
            Duration::from_millis(800),
            connection.read_to_end(&mut Vec::new()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(dir.ok("status"), idle);
        if let Some(host) = host {
            let (out, log) = dir.spawn("open town/page").finish(0);
            assert_eq!(out, "joined");
            verified(&log, &joined, "town/page", 6, true);
            dir.ok("stop");
            assert_eq!(host.finish(0).1.matches("Reader joined").count(), 1);
        } else {
            assert!(idle.starts_with("Stopped."));
            assert!(!dir.0.join("a").exists());
        }
    }
}

#[tokio::test]
async fn a_closed_or_blocked_output_pipe_is_not_success() {
    let mut objects = Objects::new();
    let block = vec![42; 512 * 1024];
    let data = add(&mut objects, &Data::new(&block).unwrap());
    let file = add(
        &mut objects,
        &File::from_parts(vec![part(&data, block.len()); 4]).unwrap(),
    );
    let root = directory(&mut objects, &[("scan", EntryKind::File, &file)]);
    publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let link = PublicLink::new(root, "town", peer).unwrap();
        for interrupt in [false, true] {
            let mut client = dir.spawn(&format!("open {link} scan"));
            let mut pipe = client.0.as_mut().unwrap().stdout.take().unwrap();
            pipe.read_exact(&mut [0; 4096]).unwrap();
            if interrupt {
                client.signal(Signal::INT);
                assert!(client.wait(130).contains("Interrupted"));
            } else {
                close_pipe(pipe);
                assert!(client.wait(1).contains("destination"));
            }
            assert!(dir.ok("status").starts_with("Stopped."));
        }
    })
    .await;
}

#[tokio::test]
async fn failed_reads_emit_no_prefix_and_do_not_cache_a_corrupt_final_part() {
    let mut objects = Objects::new();
    let first = add(&mut objects, &Data::new(&[42; 4096]).unwrap());
    let last = add(&mut objects, &Data::new(b"x").unwrap());
    objects.insert(last.clone(), b"wrong".as_slice().into());
    let file = add(
        &mut objects,
        &File::from_parts(vec![part(&first, 4096), part(&last, 1)]).unwrap(),
    );
    let book = directory(&mut objects, &[("scan", EntryKind::File, &file)]);
    let (version, _, payload) =
        verify_and_decode_envelope(&book, &objects[&book], &ObjectBounds::DRAFT_DEFAULT, DRAFT)
            .unwrap()
            .into_parts();
    let wrong = encode_envelope(&ObjectEnvelope::new(version, vec![], payload).unwrap());
    let mismatch = Cid::from_draft_sha256(&wrong);
    objects.insert(mismatch.clone(), wrong.into());
    let absent = Cid::from_draft_sha256(b"not held by publisher");
    let unknown = Cid::from_draft_sha256(b"\x7f\0");
    objects.insert(unknown.clone(), b"\x7f\0".as_slice().into());
    let root = directory(
        &mut objects,
        &[
            ("book", EntryKind::Directory, &book),
            ("bad", EntryKind::Directory, &mismatch),
            ("other", EntryKind::File, &absent),
            ("new", EntryKind::File, &unknown),
        ],
    );
    let expected = vec![
        root.clone(),
        root.clone(),
        book.clone(),
        file.clone(),
        first.clone(),
        last.clone(),
        book,
        file,
        first,
        last.clone(),
        last,
        absent.clone(),
        absent,
        unknown.clone(),
        unknown,
        mismatch,
    ];
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        reader.prompt();
        let link = PublicLink::new(root.clone(), "town", peer).unwrap();
        let (out, log) = dir.spawn(&format!("open {link} book/scan")).finish_bytes(6);
        assert!(out.is_empty() && log.contains("Integrity failure"));
        assert!(reader.at_prompt("cd town").ends_with("[/town] reader> "));
        for (path, code, message) in [
            ("book", 2, "directory"),
            ("missing", 3, "No such name"),
            ("book/missing", 3, "No such name"),
            ("book/scan", 6, "Integrity failure"),
            ("other", 4, "not held"),
            ("new", 5, "cannot read this format"),
            ("bad/scan", 7, "disagree with links"),
        ] {
            let (out, log) = dir.spawn(&format!("open town/{path}")).finish_bytes(code);
            assert!(out.is_empty() && log.contains(message), "{log}");
            assert!(log.contains(&root.to_text()) && !log.contains("VERIFIED"));
            let error = reader.at_prompt(&format!("open --verbose {path}"));
            assert!(
                error.contains(message) && error.contains(&format!("(exit {code})")),
                "{error}"
            );
            assert!(error.contains(&format!("Edition: {root}")) && !error.contains("Not joined"));
            assert!(!error.contains("VERIFIED") && !error.contains("Checked raw bytes"));
            assert!(error.contains("No file bytes written"));
        }
        reader
            .0
            .as_mut()
            .unwrap()
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"open bad/scan\nleave town\n")
            .unwrap();
        let (out, log) = reader.finish(0);
        assert!(out.is_empty() && log.contains("exit 7"));
    })
    .await;
    assert_eq!(requests, expected);
}
