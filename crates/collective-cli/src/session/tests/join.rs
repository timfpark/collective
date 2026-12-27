//! Independent public HTTP publisher and separate client/owner processes.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::Mutex;

use collective_fs::draft::FS_NAMESPACE_UUID;
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::{OP_GET_OBJECT, decode_get_object_request};
use collective_http::{LoopbackTcpListener, serve_connection};
use collective_object::{
    CompressionCodec, FormatPolicy, ObjectBounds, ObjectEnvelope, SerializationCodec,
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
pub(super) type Objects = BTreeMap<Cid, Bytes>;

fn snapshot() -> (Cid, Objects) {
    let (root, objects) = build_snapshot(
        &[
            SnapshotEntry::File {
                path: "archive/other.txt",
                bytes: b"unrelated",
            },
            SnapshotEntry::File {
                path: "page-07.txt",
                bytes: b"1890\n",
            },
        ],
        SnapshotLimits {
            max_entries: 3,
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

fn page(root: &Cid, objects: &Objects) -> Cid {
    collective_fs::draft::directory::Directory::decode(
        &collective_object::ObjectRef::public(root.clone()),
        &objects[root],
        DRAFT,
    )
    .unwrap()
    .lookup("page-07.txt")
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
}

fn check_notice(notice: &str, root: &Cid, attached: bool, serving: bool) {
    for required in [
        "DRAFT PUBLIC",
        "Direct (loopback only",
        "temporary RAM",
        "Donated: 0 B",
        "Announcing: no",
    ] {
        assert!(notice.contains(required), "{notice}");
    }
    assert!(notice.contains(&format!("Joined town at {root} (root verified)")));
    let prefix = if attached { "collective " } else { "" };
    assert!(notice.contains(&format!("Try: {prefix}open town/page-07.txt")));
    assert_eq!(notice.contains("reader>"), !attached);
    assert_eq!(notice.contains("Serving: 1 snapshot"), serving);
    assert_eq!(
        notice.contains("Peer listener: none | Serving: nothing"),
        !serving
    );
    for hidden in ["archive", "1890", "127.0.0.1", "collective://"] {
        assert!(!notice.contains(hidden));
    }
}

#[tokio::test]
async fn standalone_prompt_and_shell_dispatch_on_the_same_verified_reader() {
    let (root, objects) = snapshot();
    let root_bytes = objects[&root].len();
    let expected = vec![root.clone(), page(&root, &objects)];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&root, "town", peer));
        check_notice(&reader.prompt(), &root, false, false);
        let status = dir.ok("status");
        for field in [
            "Standalone reader",
            &format!("Joined town at {root}"),
            &format!("{root_bytes} B used / {STORE_BYTES} B limit"),
            "Network: Direct (loopback only; not anonymous)",
            "Peer listener: none | Serving: nothing",
        ] {
            assert!(status.contains(field), "{status}");
        }
        assert!(!status.contains("page-07"));
        dir.conflict(&join(&root, "Town", peer));
        assert_eq!(dir.ok("ls town"), format!("cached {root}\n"));
        let (_, failure) = dir.spawn("open town/no.txt").finish(3);
        let input = reader.0.as_mut().unwrap().stdin.as_mut().unwrap();
        input
            .write_all(b"status\nopen town/no.txt\nleave not-for-display\nleave\n\xff\n")
            .unwrap();
        input.write_all(&[b'x'; 5000]).unwrap();
        input
            .write_all(b"leave town\nopen town/page-07.txt\nleave town\n")
            .unwrap();
        let (out, log) = reader.finish(0);
        assert_eq!(out, format!("{status}1890\n"));
        assert!(log.contains("Left town.") && log.contains("hints and cache discarded"));
        assert!(
            log.contains(&format!("{} (exit 3)", failure.trim())),
            "{log}"
        );
        assert!(log.contains("Not joined") && log.contains("exit 1"));
        assert_eq!(log.matches("exit 2").count(), 3);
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
async fn attached_join_returns_to_the_shell_and_does_not_replace_a_share_or_reader() {
    let (root, objects) = snapshot();
    let expected = vec![root.clone(), page(&root, &objects), root.clone()];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        let share = dir.start_listener();
        let (out, notice) = dir.spawn(&join(&root, "town", peer)).finish(0);
        assert!(out.is_empty());
        check_notice(&notice, &root, true, true);
        let cold = dir.ok("status");
        let mut connection = TcpStream::connect(share).unwrap();
        connection.set_read_timeout(Some(WAIT)).unwrap();
        let mut reply = [0];
        connection.read_exact(&mut reply).unwrap();
        assert_eq!(reply, [1]);
        let again = join(&root, "town", peer);
        dir.spawn(&format!("{again}&net=tor")).finish(2);
        dir.spawn_with_policy(&again, true).finish(2);
        dir.conflict(&join(&Cid::from_draft_sha256(b"replacement"), "town", peer));
        dir.conflict(&join(&root, "other", peer));
        assert!(dir.spawn("ls other").finish(1).1.contains("Not joined"));
        assert_eq!(dir.ok("ls town"), format!("cached {root}\n"));
        assert_eq!(dir.spawn("open town/page-07.txt").finish(0).0, "1890\n");
        assert!(
            dir.ok("status")
                .contains("Reader: joined | Serving: 1 snapshot")
        );
        dir.ok("leave town");
        let status = dir.ok("status");
        assert!(status.contains("Reader: none | Serving: 1 snapshot"));
        assert!(!status.contains("town") && !status.contains(&root.to_text()));
        dir.spawn(&again).finish(0);
        assert_eq!(dir.ok("status"), cold);
        dir.ok("stop");
        assert_eq!(connection.read(&mut reply).unwrap(), 0);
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
        assert!(!notice.contains("Try:"));
        assert!(
            dir.ok("status")
                .contains(&format!("Joined empty at {root}"))
        );
        drop(client.0.as_mut().unwrap().stdin.take());
        client.finish(0);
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
        let mut share = dir.spawn("share");
        dir.wait_status("Serving: 1 snapshot");
        for end in ["eof", "interrupt", "stop"] {
            let mut reader = dir.spawn(&join(&root, "town", peer));
            check_notice(&reader.prompt(), &root, false, true);
            match end {
                "eof" => drop(reader.0.as_mut().unwrap().stdin.take()),
                "interrupt" => reader.signal(Signal::INT),
                _ => assert!(dir.ok("stop").starts_with("Stopped.")),
            }
            let (out, _) = reader.finish(if end == "interrupt" { 130 } else { 0 });
            assert!(out.is_empty());
            if end != "stop" {
                assert!(!share.exited());
                assert!(
                    dir.ok("status")
                        .contains("Reader: none | Serving: 1 snapshot")
                );
            }
        }
        share.finish(0);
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
            for command in [format!("join {input}"), format!("open {input} page")] {
                let (out, err) = dir.spawn(&command).finish(2);
                assert!(out.is_empty() && err.contains("No connection attempted"));
            }
            if attached {
                let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
                let staged = client
                    .prepare(Role::Reader as u8, input.as_bytes())
                    .await
                    .unwrap();
                assert_eq!(staged.commit().await.unwrap(), Err(Rejection::InvalidLink));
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
        dir.spawn_with_policy(&format!("join {public}"), true)
            .finish(2);
        dir.spawn_with_policy(&format!("open {public} page"), true)
            .finish(2);
        dir.spawn(&format!("open {public} page --tor-only"))
            .finish(2);
        dir.spawn(&format!("open {public} dir/../page")).finish(2);
        if let Some(host) = host {
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            assert!(matches!(
                client
                    .open(format!("{public} dir/../page").as_bytes())
                    .await
                    .unwrap(),
                Err(Rejection::InvalidPath)
            ));
            assert!(dir.ok("status").contains("Reader: none"));
            dir.ok("stop");
            host.finish(0);
        } else {
            assert!(!dir.0.join("a").exists());
        }
    }
    let dir = PrivateDir::new();
    let host = dir.spawn_with_policy("host", true);
    dir.wait_status("Foreground host");
    assert!(
        dir.spawn(&format!("join {public}"))
            .finish(2)
            .1
            .contains("Tor-only")
    );
    assert!(
        dir.spawn(&format!("open {public} page"))
            .finish(2)
            .1
            .contains("Tor-only")
    );
    assert!(dir.ok("status").contains("Reader: none"));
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

#[tokio::test]
async fn failed_joins_never_bind_and_only_request_the_submitted_root() {
    let (root, mut objects) = snapshot();
    let envelope =
        verify_and_decode_envelope(&root, &objects[&root], &ObjectBounds::DRAFT_DEFAULT, DRAFT)
            .unwrap();
    let wrong_kind = page(&root, &objects);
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
    let cases = [
        (corrupt, 6, "Integrity failure"),
        (wrong_kind, 7, "valid public directory"),
        (mismatch, 7, "disagree with links"),
        (unsupported, 5, "cannot read this format"),
        (Cid::from_draft_sha256(b"absent"), 4, "not held"),
    ];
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
