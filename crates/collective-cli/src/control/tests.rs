use std::fs::{self, Permissions};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::net::UnixListener;
use tokio::sync::oneshot;

use super::*;
use endpoint::NAME;

struct PrivateDir(PathBuf);

impl PrivateDir {
    fn new() -> Self {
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

const PROBE: u8 = 7;

async fn with_server(clients: impl AsyncFnOnce(&Path)) {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).await.unwrap();
    let (stop, stopped) = oneshot::channel();
    let mut calls = 0;
    let probe = async |op: u8, body: &[u8]| {
        if op != PROBE {
            return Err(Rejection::Unsupported);
        }
        calls += 1;
        let mut reply = vec![calls];
        reply.extend_from_slice(body);
        Ok(reply)
    };
    let (result, ()) = timeout(DEADLINE * 3, async {
        tokio::join!(
            server.serve(probe, async { stopped.await.unwrap() }),
            async {
                clients(&dir.0).await;
                stop.send(()).unwrap();
            },
        )
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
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
        assert!(matches!(Server::bind(dir).await, Err(e) if e.kind() == ErrorKind::AddrInUse));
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
            (vec![2, PROBE, 0, 0], Rejection::Unsupported),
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
        assert_eq!(stalled.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(request(dir, PROBE, &[]).await.unwrap(), Ok(vec![1]));
    })
    .await;
}

#[tokio::test]
async fn missing_or_invalid_reply_is_not_success() {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).await.unwrap();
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
async fn stop_cancels_an_active_exchange_and_releases_the_endpoint() {
    let dir = PrivateDir::new();
    let server = Server::bind(&dir.0).await.unwrap();
    let (stop, stopped) = oneshot::channel();
    let mut stop = Some(stop);
    let handler = async |_, _: &[u8]| {
        stop.take().unwrap().send(()).unwrap();
        std::future::pending().await
    };
    let (served, reply) = timeout(DEADLINE, async {
        tokio::join!(
            server.serve(handler, async { stopped.await.unwrap() }),
            request(&dir.0, PROBE, &[]),
        )
    })
    .await
    .unwrap();
    served.unwrap();
    assert!(reply.is_err());
    assert!(!dir.0.join(NAME).exists());
    drop(Server::bind(&dir.0).await.unwrap());
    assert!(!dir.0.join(NAME).exists());
}

#[tokio::test]
async fn only_an_exclusive_binder_can_recover_a_refused_private_socket() {
    let dir = PrivateDir::new();
    let path = dir.0.join(NAME);
    let other = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(Server::bind(&dir.0).await, Err(e) if e.kind() == ErrorKind::AddrInUse));
    drop(other);
    assert!(request(&dir.0, PROBE, &[]).await.is_err());
    let lease = fs::File::open(&dir.0).unwrap();
    lease.try_lock().unwrap();
    assert!(matches!(Server::bind(&dir.0).await, Err(e) if e.kind() == ErrorKind::AddrInUse));
    assert!(path.exists());
    drop(lease);
    drop(Server::bind(&dir.0).await.unwrap());
    assert!(!path.exists());
}

#[tokio::test]
async fn both_sides_refuse_unsafe_locations_without_repairing_or_removing_them() {
    async fn denied(dir: &Path) {
        assert!(
            matches!(Server::bind(dir).await, Err(e) if e.kind() == ErrorKind::PermissionDenied)
        );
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
    let server = Server::bind(&dir.0).await.unwrap();
    fs::rename(&path, dir.0.join("original")).unwrap();
    let _other = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    let stopped = server
        .serve(async |_, _| unreachable!(), std::future::ready(()))
        .await;
    assert!(stopped.is_err());
    assert!(path.exists());
}
