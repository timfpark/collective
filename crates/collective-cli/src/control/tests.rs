use std::cell::Cell;
use std::fs::{self, Permissions};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::net::UnixListener;
use tokio::sync::oneshot;

use super::*;
use endpoint::NAME;

pub(crate) struct PrivateDir(pub(crate) PathBuf);

impl PrivateDir {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("ipc-{}-{id}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

// Model the descriptor a child inherits between fork and exec, without
// depending on a second process winning a race with the lock holder.
tokio::task_local! {
    static INHERITED: Cell<Option<fs::File>>;
}

pub(super) fn duplicate_lease(file: &fs::File) {
    let _ = INHERITED.try_with(|slot| {
        assert!(slot.replace(Some(file.try_clone().unwrap())).is_none());
    });
}

async fn assert_unlocked_after(dir: &Path, action: impl Future<Output = ()>) {
    let inherited = INHERITED
        .scope(Cell::new(None), async {
            action.await;
            INHERITED.with(Cell::take).expect("no directory lease")
        })
        .await;
    let mut probe = directory(dir, false).unwrap().unwrap();
    assert!(
        probe.try_lock().unwrap(),
        "inherited descriptor kept the lock"
    );
    drop(inherited);
}

const PROBE: u8 = 7;

async fn with_server(clients: impl AsyncFnOnce(&Path)) {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).unwrap();
    let calls = Cell::new(0);
    let probe = async |request: Request<'_>| {
        let body = match request {
            Request::Command(PROBE, body) => body,
            Request::Stage(PROBE, body, confirmation) => confirmation
                .propose(std::future::ready(Ok(body)), |bytes| bytes)
                .await?
                .unwrap(),
            _ => return Ok(Response::Reply(Err(Rejection::Unsupported))),
        };
        calls.set(calls.get() + 1);
        let mut reply = vec![calls.get()];
        reply.extend_from_slice(body);
        Ok(Response::Reply(Ok(reply)))
    };
    timeout(DEADLINE * 3, async {
        tokio::select! {
            _ = server.serve(probe) => panic!("unexpected shutdown"),
            () = clients(&dir.0) => {}
        }
    })
    .await
    .unwrap();
    server.close().unwrap();
    assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
}

#[tokio::test]
async fn prepared_work_requires_one_complete_commit_before_taking_effect() {
    with_server(async |dir| {
        for bytes in [&[][..], &[COMMIT, COMMIT], &[0]] {
            let mut stream = endpoint::connect(dir).await.unwrap();
            write_body(&mut stream, STAGED, PROBE, &[]).await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), READY);
            let mut proposal = [0; 4];
            stream.read_exact(&mut proposal).await.unwrap();
            assert_eq!(proposal, [VERSION, 0, 0, 0]);
            stream.write_all(bytes).await.unwrap();
            stream.shutdown().await.unwrap();
            assert!(read_reply(&mut stream).await.is_err());
        }
        assert_eq!(request(dir, PROBE, &[]).await.unwrap(), Ok(vec![1]));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn capture_counts_against_review_and_ready_cannot_extend_transfer() {
    use futures_util::FutureExt;
    use tokio::time::advance;

    let reserve = async || {
        let (client, mut owner) = UnixStream::pair().unwrap();
        let id = OfferId::new([1; 16], 1);
        write_body(&mut owner, VERSION, 0, id.bytes())
            .await
            .unwrap();
        let reservation = Attachment(client, Instant::now() + DEADLINE)
            .reserve("town")
            .await
            .unwrap()
            .unwrap();
        (reservation, owner)
    };
    let (mut reviewing, _owner) = reserve().await;
    advance(Duration::from_secs(299)).await;
    let mut pending = std::pin::pin!(reviewing.review(std::future::pending::<()>()));
    assert!(pending.as_mut().now_or_never().is_none());
    advance(Duration::from_secs(1)).await;
    assert_eq!(pending.await.unwrap_err().kind(), ErrorKind::TimedOut);

    let (reservation, mut owner) = reserve().await;
    let root = collective_object::Cid::from_draft_sha256(b"root");
    let mut transfer = std::pin::pin!(reservation.transfer(&root, crate::import::Entries::new()));
    assert!(transfer.as_mut().now_or_never().is_none());
    advance(Duration::from_secs(29)).await;
    owner.write_u8(READY).await.unwrap();
    write_body(&mut owner, VERSION, 0, b"binding")
        .await
        .unwrap();
    let mut prepared = transfer.await.unwrap();
    prepared.proposal().await.unwrap().unwrap();
    let mut pending = std::pin::pin!(prepared.commit());
    assert!(pending.as_mut().now_or_never().is_none());
    advance(Duration::from_secs(1)).await;
    assert_eq!(pending.await.unwrap_err().kind(), ErrorKind::TimedOut);
}

#[tokio::test]
async fn the_seventeenth_exchange_does_not_queue_or_displace_a_pending_client() {
    with_server(async |dir| {
        let mut held = Vec::new();
        for _ in 0..16 {
            let mut client = Attachment::connect(dir)
                .await
                .unwrap()
                .prepare(PROBE, &[])
                .await
                .unwrap();
            assert_eq!(client.proposal().await.unwrap(), Ok(Vec::new()));
            held.push(client);
        }
        // A refused socket can already be closed by the time peer_cred runs.
        let mut extra = UnixStream::connect(dir.join(NAME)).await.unwrap();
        assert_eq!(
            timeout(DEADLINE / 2, extra.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        for (i, client) in held.into_iter().enumerate() {
            assert_eq!(client.commit().await.unwrap(), Ok(vec![i as u8 + 1]));
        }
    })
    .await;
}

#[tokio::test]
async fn independent_connections_reach_one_private_owner_until_shutdown() {
    with_server(async |dir| {
        let meta = fs::symlink_metadata(dir.join(NAME)).unwrap();
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.uid(), rustix::process::geteuid().as_raw());
        assert_eq!(meta.mode() & 0o777, 0o600);
        assert_eq!(
            request(dir, PROBE, &[0, 255]).await.unwrap(),
            Ok(vec![1, 0, 255])
        );
        assert!(matches!(Server::bind(dir), Err(e) if e.kind() == ErrorKind::AddrInUse));
        assert_eq!(request(dir, PROBE, &[]).await.unwrap(), Ok(vec![2]));
    })
    .await;
}

#[tokio::test]
async fn rejects_bad_frames_before_dispatch_and_bounds_both_directions() {
    with_server(async |dir| {
        for (frame, reason) in [
            (vec![1], Rejection::Malformed),
            (vec![1, PROBE, 0, 1], Rejection::Malformed),
            (vec![1, PROBE, 0, 0, 9], Rejection::Malformed),
            (vec![3, PROBE, 0, 0], Rejection::Unsupported),
            (vec![1, PROBE, 255, 255], Rejection::TooLarge),
        ] {
            let mut stream = UnixStream::connect(dir.join(NAME)).await.unwrap();
            stream.write_all(&frame).await.unwrap();
            stream.shutdown().await.unwrap();
            assert_eq!(
                read_frame(&mut stream).await.unwrap(),
                [1, reason as u8, 0, 0]
            );
        }
        assert_eq!(
            request(dir, 99, b"private").await.unwrap(),
            Err(Rejection::Unsupported)
        );
        let body = vec![1; MAX_BODY + 1];
        assert_eq!(
            request(dir, PROBE, &body).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            request(dir, PROBE, &body[..MAX_BODY - 1]).await.unwrap(),
            Ok(vec![1; MAX_BODY])
        );
        assert_eq!(
            request(dir, PROBE, &body[..MAX_BODY]).await.unwrap(),
            Err(Rejection::TooLarge)
        );
    })
    .await;
}

#[tokio::test]
async fn disconnect_and_incomplete_request_do_not_strand_the_listener() {
    with_server(async |dir| {
        let path = dir.join(NAME);
        drop(UnixStream::connect(&path).await.unwrap());
        let mut stalled = UnixStream::connect(&path).await.unwrap();
        stalled.write_all(&[1]).await.unwrap();
        assert_eq!(request(dir, PROBE, &[]).await.unwrap(), Ok(vec![1]));
        assert_eq!(stalled.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(request(dir, PROBE, &[]).await.unwrap(), Ok(vec![2]));
    })
    .await;
}

#[tokio::test]
async fn missing_or_invalid_reply_is_not_success() {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).unwrap();
    let bad_reply = async {
        let (mut stream, _) = server.listener.accept().await.unwrap();
        read_frame(&mut stream).await.unwrap();
        stream.write_all(&[1, 0, 0, 2, 42]).await.unwrap();
    };
    let (result, ()) = tokio::join!(request(&dir.0, PROBE, &[]), bad_reply);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
    let error = request(&dir.0, PROBE, &[]).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
}

#[tokio::test]
async fn only_a_complete_listing_reply_can_report_an_empty_directory() {
    for frame in [
        &[VERSION, 0, 0, 0][..],
        &[LISTING, 0, 0, 0, 0, 1],
        &[LISTING, 1, 0, 0, 0, 0, b'x'],
        &[LISTING, 2, 0, 0, 0, 0],
    ] {
        let (client, mut owner) = UnixStream::pair().unwrap();
        let client = Attachment(client, Instant::now() + DEADLINE);
        let (result, ()) = tokio::join!(client.listing(PROBE, b"ls town"), async {
            read_frame(&mut owner).await.unwrap();
            owner.write_all(frame).await.unwrap();
            owner.shutdown().await.unwrap();
        });
        assert!(matches!(result, Err(e) if e.kind() == ErrorKind::InvalidData));
    }
}

#[tokio::test]
async fn file_bytes_require_a_bounded_length_and_a_complete_success_receipt() {
    use collective_fs::draft::file::MAX_FILE_BYTES;
    use collective_object::Cid;

    let mut receipt = vec![1];
    receipt.extend_from_slice(Cid::from_draft_sha256(b"root").as_canonical_bytes());
    for (length, bytes, tag, metadata) in [
        (MAX_FILE_BYTES as u32 + 1, &b""[..], 0, receipt.as_slice()),
        (4, b"abc", 0, &receipt),
        (3, b"abc", Rejection::Integrity as u8, &receipt),
        (3, b"abc", 0, &receipt[..4]),
        (0, b"", 0, &[]),
    ] {
        let (client, mut owner) = UnixStream::pair().unwrap();
        owner.write_u32(length).await.unwrap();
        owner.write_all(bytes).await.unwrap();
        write_frame(&mut owner, tag, metadata).await.unwrap();
        let client = Attachment(client, Instant::now() + DEADLINE);
        assert!(client.open(b"town/page").await.is_err());
    }
}

#[tokio::test]
async fn stop_cancels_an_active_exchange_and_releases_the_endpoint() {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).unwrap();
    let (stop, stopped) = oneshot::channel();
    let stop = Cell::new(Some(stop));
    let handler = async |request: Request<'_>| {
        if matches!(request, Request::Command(PROBE, [])) {
            stop.take().unwrap().send(()).unwrap();
            return std::future::pending().await;
        }
        Ok(Response::Stop(Ok(Vec::new())))
    };
    let ((), reply, stopped) = timeout(DEADLINE, async {
        tokio::join!(
            async {
                let ack = server.serve(handler).await.unwrap();
                server.close().unwrap();
                ack.acknowledge().await.unwrap();
            },
            request(&dir.0, PROBE, &[]),
            async {
                stopped.await.unwrap();
                request(&dir.0, 0, &[]).await
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(stopped.unwrap(), Ok(vec![]));
    assert!(reply.is_err());
    assert!(!dir.0.join(NAME).exists());
    drop(Server::bind(&dir.0).unwrap());
    assert!(!dir.0.join(NAME).exists());
}

#[tokio::test]
async fn occupied_releases_its_probe_on_absence_and_invalid_state() {
    let dir = PrivateDir::new();
    assert_unlocked_after(&dir.0, async {
        assert!(!occupied(&dir.0).unwrap());
    })
    .await;
    fs::write(dir.0.join(NAME), b"keep").unwrap();
    assert_unlocked_after(&dir.0, async {
        assert_eq!(occupied(&dir.0).unwrap_err().kind(), ErrorKind::InvalidData);
    })
    .await;
}

#[tokio::test]
async fn dropping_the_account_gate_releases_its_lock() {
    let dir = PrivateDir::new();
    let mut contender = directory(&dir.0, false).unwrap().unwrap();
    assert_unlocked_after(&dir.0, async {
        let gate = crate::session::account_lock(&dir.0, false)
            .await
            .unwrap()
            .unwrap();
        assert!(!contender.try_lock().unwrap());
        drop(gate);
    })
    .await;
}

#[tokio::test]
async fn recovery_requires_exclusive_access_and_a_refusal_but_never_binds() {
    let dir = PrivateDir::new();
    let gate = crate::session::account_lock(&dir.0, false)
        .await
        .unwrap()
        .unwrap();
    let owner = dir.0.join("host");
    let mut contender = directory(&owner, true).unwrap().unwrap();
    let path = owner.join(NAME);
    let other = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    assert_unlocked_after(&owner, async {
        let Endpoint::Unleased(socket) = probe(&owner).unwrap() else {
            panic!("expected unleased socket");
        };
        assert!(!contender.try_lock().unwrap());
        assert_eq!(
            socket.recover_stale(&gate).await.unwrap_err().kind(),
            ErrorKind::AddrInUse
        );
    })
    .await;
    drop(other);
    assert!(Server::bind(&owner).is_err());
    assert!(path.exists());
    let Endpoint::Unleased(socket) = probe(&owner).unwrap() else {
        panic!("expected unleased socket");
    };
    socket.recover_stale(&gate).await.unwrap();
    assert!(!path.exists());
    assert!(contender.try_lock().unwrap());
}

#[tokio::test]
async fn refusal_does_not_authorize_removing_a_replacement() {
    for replace_dir in [false, true] {
        let dir = PrivateDir::new();
        let gate = crate::session::account_lock(&dir.0, false)
            .await
            .unwrap()
            .unwrap();
        let owner = dir.0.join("host");
        directory(&owner, true).unwrap().unwrap();
        let path = owner.join(NAME);
        let stale = || {
            drop(UnixListener::bind(&path).unwrap());
            fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        };
        stale();
        let Endpoint::Unleased(socket) = probe(&owner).unwrap() else {
            panic!("expected unleased socket");
        };
        let saved = dir.0.join("saved");
        if replace_dir {
            fs::rename(&owner, &saved).unwrap();
            directory(&owner, true).unwrap().unwrap();
            fs::rename(saved.join(NAME), &path).unwrap();
        } else {
            fs::rename(&path, &saved).unwrap();
            stale();
        }
        assert!(socket.recover_stale(&gate).await.is_err());
        assert!(path.exists());
    }
}

#[tokio::test]
async fn both_sides_refuse_unsafe_locations_without_repairing_or_removing_them() {
    async fn denied(dir: &Path) {
        assert!(matches!(Server::bind(dir), Err(e) if e.kind() == ErrorKind::PermissionDenied));
        assert_eq!(
            request(dir, PROBE, &[]).await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
    }

    let dir = PrivateDir::new();
    fs::set_permissions(&dir.0, Permissions::from_mode(0o750)).unwrap();
    denied(&dir.0).await;
    fs::set_permissions(&dir.0, Permissions::from_mode(0o700)).unwrap();
    let alias = dir.0.join("alias");
    symlink(&dir.0, &alias).unwrap();
    denied(&alias).await;

    let path = dir.0.join(NAME);
    fs::write(&path, b"keep").unwrap();
    denied(&dir.0).await;
    assert_eq!(fs::read(&path).unwrap(), b"keep");
    fs::remove_file(&path).unwrap();
    symlink("absent", &path).unwrap();
    denied(&dir.0).await;
    assert!(path.is_symlink());
    fs::remove_file(&path).unwrap();
    let _socket = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o660)).unwrap();
    denied(&dir.0).await;
    assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o660);
}

#[tokio::test]
async fn shutdown_never_unlinks_a_replacement_socket() {
    let dir = PrivateDir::new();
    let path = dir.0.join(NAME);
    assert_unlocked_after(&dir.0, async {
        let server = Server::bind(&dir.0).unwrap();
        fs::rename(&path, dir.0.join("original")).unwrap();
        let _other = UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        let stopped = server.close();
        assert!(stopped.is_err());
        assert!(path.exists());
    })
    .await;
}
