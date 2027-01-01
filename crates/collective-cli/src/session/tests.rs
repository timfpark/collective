//! Run each owner and client in its own process. Only this test executable
//! accepts a fixture, and every case uses a new private IPC namespace.

#[path = "../../tests/support/crash.rs"]
mod crash;
mod join;
mod multi;
mod open;
mod serve;

use std::env;
use std::fs::{self, Permissions};
use std::future::pending;
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{self, Child, Command, ExitCode, Stdio};
use std::time::{Duration, Instant};

use collective_object::Cid;
use rustix::process::{Pid, Signal, kill_process};
use tokio::io::AsyncWriteExt;

use super::*;
use crate::control::PrivateDir;

const WAIT: Duration = Duration::from_secs(6);
const RECOVER: &str = "stop --recover-stale";
const ONE_READER: &str = "Readers: 1 joined";
const NO_READERS: &str = "Readers: 0 joined";
const PRIVATE: &[u8] = b"not-for-display/path collective://public/cid?peer=127.0.0.1:1234";
const REJECT: &[u8] = b"not-for-display: unconfirmed";

struct Fixtures;

impl Handlers for Fixtures {
    async fn verify_root(&self, host: &Host, root: &Cid) -> Reply<reader::Root> {
        assert_eq!(host.config().cache_policy, CachePolicy::Disabled);
        if root == &Cid::from_draft_sha256(REJECT) {
            return Err(Rejection::Failed);
        }
        if root == &Cid::from_draft_sha256(PRIVATE) {
            return Ok(reader::Root {
                raw: PRIVATE.into(),
                first_file: None,
                transferred: PRIVATE.len() as u64,
            });
        }
        Preview.verify_root(host, root).await
    }

    async fn prepare_share(&self, input: &[u8], parent: Option<&Host>) -> Reply<(Share, u64)> {
        let host = engine(parent, None, None)?;
        let link = fixture(input, &host).await?;
        Ok((Share { host, link }, PRIVATE.len() as u64))
    }

    async fn read(
        &self,
        source: &mut reader::Source<'_>,
        reader: &reader::Joined,
        action: &Action,
    ) -> Response {
        if matches!(action, Action::Open(path) if path == "fixture/pending") {
            let _reading = UnixStream::connect("reading").unwrap();
            return pending().await;
        }
        let host = source.host;
        assert_eq!(host.known_peers().len(), 1);
        assert!(host.config().replication.is_none());
        assert!(host.config().shard_replication.is_none());
        Preview.read(source, reader, action).await
    }
}

fn reader_input(bytes: &[u8]) -> String {
    PublicLink::new(
        Cid::from_draft_sha256(bytes),
        "fixture",
        (Ipv4Addr::LOCALHOST, 1).into(),
    )
    .unwrap()
    .to_string()
}

async fn fixture(input: &[u8], session: &Host) -> Reply<PublicLink> {
    let usage = session.store().storage_usage().await.unwrap();
    assert_eq!(usage.live_bytes(), 0);
    assert_eq!(usage.budget_bytes, STORE_BYTES);
    assert!(session.known_peers().is_empty());
    assert!(session.config().replication.is_none());
    assert!(session.config().shard_replication.is_none());
    let cid = Cid::from_draft_sha256(PRIVATE);
    session
        .store()
        .put_object(&cid, PRIVATE.into())
        .await
        .unwrap();
    match input {
        REJECT => Err(Rejection::Failed),
        b"wait" => pending().await,
        PRIVATE | b"listener" => {
            // A real loopback listener and an in-flight connection, scoped to
            // the share. Give the test the port out of band, never in logs.
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            if input == b"listener" {
                UnixStream::connect("notice")
                    .unwrap()
                    .write_all(&address.port().to_be_bytes())
                    .unwrap();
            }
            drop(
                session
                    .spawn_background(async move {
                        let (mut connection, _) = listener.accept().await.unwrap();
                        connection.write_u8(1).await.unwrap();
                        pending::<()>().await;
                    })
                    .unwrap(),
            );
            Ok(PublicLink::new(cid, "fixture", address).unwrap())
        }
        _ => Err(Rejection::Malformed),
    }
}

#[test]
#[ignore = "invoked by the isolated process tests"]
fn process_entry() {
    // Delimit the test harness's own preamble from actual command stdout.
    println!("--command--");
    let input;
    let (operation, verbose) = match env::var("COLLECTIVE_TEST_OPERATION").unwrap().as_str() {
        command @ ("reader" | "failed-join") => {
            input = reader_input(if command == "reader" { PRIVATE } else { REJECT });
            (
                Operation::Start(Owner::Standalone(Role::Reader), input.as_bytes()),
                false,
            )
        }
        "fixture-share" => (
            Operation::Start(Owner::Standalone(Role::Share), PRIVATE),
            false,
        ),
        "reject" => (
            Operation::Start(Owner::Standalone(Role::Share), REJECT),
            false,
        ),
        "listener" => (
            Operation::Start(Owner::Standalone(Role::Share), b"listener"),
            false,
        ),
        "wait" => (
            Operation::Start(Owner::Standalone(Role::Share), b"wait"),
            false,
        ),
        command => {
            let args = command
                .split_ascii_whitespace()
                .map(Into::into)
                .collect::<Vec<_>>();
            match crate::parse_command(args.into_iter()) {
                Ok((crate::Command::Local(command), verbose)) => (command, verbose),
                Err(error) => exit(crate::command_error(error).unwrap()),
                _ => panic!("expected local control command"),
            }
        }
    };
    let root = PathBuf::from(env::var_os("COLLECTIVE_TEST_ROOT").unwrap());
    exit(crate::finish_session(run_in(&root, operation, Fixtures, verbose), verbose).unwrap());
}

fn exit(code: ExitCode) -> ! {
    let value = [0, 1, 2, 3, 4, 5, 6, 7, 130]
        .into_iter()
        .find(|&value| code == ExitCode::from(value))
        .unwrap();
    process::exit(value.into());
}

fn wait_until(mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < WAIT, "child did not reach expected state");
        std::thread::sleep(Duration::from_millis(5));
    }
}

struct Running(Option<Child>);

impl Running {
    fn crash(mut self) {
        crash::for_recovery(self.0.as_mut().unwrap());
        self.0 = None;
    }

    fn signal(&self, signal: Signal) {
        let pid = self.0.as_ref().unwrap().id().try_into().unwrap();
        kill_process(Pid::from_raw(pid).unwrap(), signal).unwrap();
    }

    fn exited(&mut self) -> bool {
        self.0.as_mut().unwrap().try_wait().unwrap().is_some()
    }

    fn notice(&mut self, suffix: &'static [u8]) -> String {
        let child = self.0.as_mut().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut notice = Vec::new();
            while !notice.ends_with(suffix) && notice.len() < 4096 {
                let mut buf = [0; 256];
                let n = stderr.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                notice.extend_from_slice(&buf[..n]);
            }
            send.send((stderr, String::from_utf8(notice).unwrap()))
                .unwrap();
        });
        let (stderr, notice) = receive.recv_timeout(WAIT).unwrap();
        child.stderr = Some(stderr);
        assert!(notice.as_bytes().ends_with(suffix), "{notice}");
        notice
    }

    fn collect(mut self, expected: i32) -> (String, String) {
        wait_until(|| self.exited());
        let out = self.0.take().unwrap().wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(expected), "{out:?}");
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        (stdout, stderr)
    }

    fn wait(self, expected: i32) -> String {
        let (_, stderr) = self.collect(expected);
        for marker in ["not-for-display", "collective://", "127.0.0.1", "cid?"] {
            assert!(!stderr.contains(marker));
        }
        stderr
    }

    fn finish_bytes(mut self, expected: i32) -> (Vec<u8>, String) {
        // Files can exceed a pipe buffer. Drain while retaining the process
        // deadline and without interpreting the file as text.
        let mut pipe = self.0.as_mut().unwrap().stdout.take().unwrap();
        let drain = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            pipe.read_to_end(&mut bytes).unwrap();
            bytes
        });
        let stderr = self.wait(expected);
        let mut stdout = drain.join().unwrap();
        let marker = b"--command--\n";
        let start = stdout
            .windows(marker.len())
            .position(|s| s == marker)
            .unwrap();
        stdout.drain(..start + marker.len());
        (stdout, stderr)
    }

    fn finish(self, expected: i32) -> (String, String) {
        let (bytes, stderr) = self.finish_bytes(expected);
        let stdout = String::from_utf8(bytes).unwrap();
        for marker in ["not-for-display", "collective://", "cid?"] {
            assert!(!stdout.contains(marker));
        }
        for line in stdout.lines().filter(|line| line.contains("127.0.0.1")) {
            assert!(line.starts_with("Peer listener: 127.0.0.1:"), "{line}");
        }
        (stdout, stderr)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let status = child.wait().unwrap();
            if status.code().is_none()
                && let Some(dir) = env::var_os("COLLECTIVE_DX_CHILDREN")
            {
                fs::write(Path::new(&dir).join("killed-child"), []).unwrap();
            }
        }
    }
}

impl PrivateDir {
    fn spawn(&self, operation: &str) -> Running {
        self.spawn_with_policy(operation, false)
    }

    fn spawn_with_policy(&self, operation: &str, tor_only: bool) -> Running {
        self.spawn_in(operation, &self.0, tor_only)
    }

    fn spawn_in(&self, operation: &str, cwd: &Path, tor_only: bool) -> Running {
        let mut command = Command::new(env::current_exe().unwrap());
        command.env_remove("COLLECTIVE_TOR_ONLY");
        if tor_only {
            command.env("COLLECTIVE_TOR_ONLY", "1");
        }
        let child = command
            .args([
                "--ignored",
                "--exact",
                "session::tests::process_entry",
                "--nocapture",
            ])
            .env("COLLECTIVE_TEST_OPERATION", operation)
            .env("COLLECTIVE_TEST_ROOT", self.0.join("a"))
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        Running(Some(child))
    }

    fn ok(&self, operation: &str) -> String {
        let (stdout, stderr) = self.spawn(operation).finish(0);
        assert!(stderr.is_empty(), "{stderr}");
        stdout
    }

    fn cache_report(&self) -> String {
        let (summary, details) = self.spawn("status --verbose").finish(0);
        assert!(!summary.contains(" B used") && !summary.contains("Reader slots:"));
        assert!(details.contains(" B used") && details.contains("Reader slots:"));
        details
    }

    fn wait_status(&self, text: &str) {
        wait_until(|| self.ok("status").contains(text));
    }

    fn start_listener(&self) -> SocketAddr {
        let notice = UnixListener::bind(self.0.join("notice")).unwrap();
        assert!(self.ok("listener").is_empty());
        let mut port = [0; 2];
        notice.accept().unwrap().0.read_exact(&mut port).unwrap();
        (Ipv4Addr::LOCALHOST, u16::from_be_bytes(port)).into()
    }

    fn conflict(&self, operation: &str) {
        let (stdout, stderr) = self.spawn(operation).finish(1);
        assert!(stdout.is_empty());
        assert!(stderr.contains("conflict"), "{stderr}");
    }
}

fn unknown(client: Running) {
    let (stdout, stderr) = client.finish(1);
    assert!(stdout.is_empty());
    assert!(stderr.starts_with("UNKNOWN: check the owning terminal"));
    assert!(stderr.contains("collective status"));
    assert!(!stderr.contains("Stopped") && !stderr.contains("Sharing nothing"));
    assert!(!stderr.contains("No sessions running"));
}

#[test]
fn withdrawal_never_reports_an_all_clear_for_an_unchecked_reader() {
    let dir = PrivateDir::new();
    let share = dir.spawn("fixture-share");
    dir.wait_status("Serving: 1 snapshot");
    let reader = dir.0.join("a/reader");
    crate::control::directory(&reader, true).unwrap().unwrap();
    fs::write(reader.join("control.sock"), b"not a socket").unwrap();
    unknown(dir.spawn("unserve --verbose"));
    share.finish(0);
    assert!(!dir.0.join("a/share/control.sock").exists());
    assert!(reader.join("control.sock").exists());
}

#[test]
fn attached_roles_outlive_clients_and_stop_drains_the_owner_before_success() {
    let dir = PrivateDir::new();
    for command in ["status", "stop", RECOVER] {
        assert!(dir.ok(command).starts_with("Stopped."));
        assert!(!dir.0.join("a").exists());
    }
    assert!(dir.spawn("leave town").finish(1).1.contains("Not joined"));
    assert!(!dir.0.join("a").exists());
    let host = dir.spawn("host --verbose");
    dir.wait_status("Foreground host");
    let idle = dir.ok("status");
    for field in [
        "Foreground host (idle)",
        "Evictable RAM cache",
        "Offline copies: none",
        "Network: inactive",
        "Donated: 0 B",
        "Peer listener: none",
        "Serving: nothing",
        "Announcing: no",
        NO_READERS,
    ] {
        assert!(idle.contains(field), "{idle}");
    }
    let details = dir.cache_report();
    assert!(details.contains("0 B used") && details.contains("0/8 occupied"));
    dir.conflict("host");
    for operation in ["reject", "failed-join"] {
        assert!(dir.spawn(operation).finish(1).1.contains("Cannot start"));
    }
    assert_eq!(dir.ok("status"), idle);
    assert!(dir.ok("reader").is_empty());
    assert!(dir.ok("reader").is_empty());
    let address = dir.start_listener();
    let mut connection = TcpStream::connect(address).unwrap();
    connection.set_read_timeout(Some(WAIT)).unwrap();
    connection.read_exact(&mut [0]).unwrap();
    dir.conflict("fixture-share");
    let status = dir.ok("status");
    assert!(status.contains(ONE_READER));
    assert!(status.contains("Serving: 1 snapshot"));

    assert!(dir.ok("stop").starts_with("Stopped."));
    assert!(!dir.0.join("a/host/control.sock").exists());
    assert!(TcpStream::connect(address).is_err());
    assert_eq!(connection.read(&mut [0]).unwrap(), 0);
    let (stdout, log) = host.finish(0);
    assert!(stdout.is_empty());
    for event in [
        "Foreground host",
        "Donated: 0 B",
        "Reader joined",
        "Sharing confirmed",
        "Transferred:",
        "Control error",
        "Sessions discarded: 2",
    ] {
        assert!(log.contains(event), "{log}");
    }
    assert!(dir.ok("stop").starts_with("Stopped."));
    let fresh = dir.spawn("host");
    dir.wait_status("Foreground host");
    assert_eq!(dir.ok("status"), idle);
    fresh.signal(Signal::TERM);
    fresh.finish(130);
    assert!(dir.ok("status").starts_with("Stopped."));
}

#[test]
fn interrupting_a_client_drops_only_its_pending_operation() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host --verbose");
    dir.wait_status("Foreground host");
    dir.ok("reader");
    let client = dir.spawn("wait");
    dir.wait_status("Serving: pending");
    dir.conflict("fixture-share");
    client.signal(Signal::INT);
    client.finish(130);
    dir.wait_status("Serving: nothing");
    assert!(dir.ok("status").contains(ONE_READER));
    dir.ok("fixture-share");
    host.signal(Signal::INT);
    let (_, log) = host.finish(130);
    assert!(log.contains("Sessions discarded: 2"));
    assert!(dir.ok("status").starts_with("Stopped."));
}

#[test]
fn losing_the_owner_during_attachment_does_not_replay_the_operation() {
    for stop in [false, true] {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        let client = dir.spawn("wait");
        dir.wait_status("Serving: pending");
        if stop {
            dir.ok("stop");
            host.finish(0);
        } else {
            host.signal(Signal::HUP);
            host.finish(130);
        }
        unknown(client);
        assert!(!dir.0.join("a/share").exists());
        assert!(dir.ok("status").starts_with("Stopped."));
    }
}

#[test]
fn standalone_owners_have_separate_lifetimes_and_stop_reaches_both() {
    let dir = PrivateDir::new();
    let other = PrivateDir::new();
    let separate = other.spawn("host");
    other.wait_status("Foreground host");
    let mut share = dir.spawn("fixture-share");
    dir.wait_status("Standalone");
    for signal in [Signal::INT, Signal::TERM, Signal::HUP] {
        let reader = dir.spawn("reader");
        dir.wait_status(ONE_READER);
        dir.conflict("host");
        dir.conflict("reader");
        dir.conflict("fixture-share");
        reader.signal(signal);
        reader.finish(130);
        assert!(!share.exited());
        let status = dir.ok("status");
        assert!(status.contains(NO_READERS));
        assert!(status.contains("Serving: 1 snapshot"));
    }
    let reader = dir.spawn("reader");
    dir.wait_status(ONE_READER);
    assert!(dir.ok("stop").starts_with("Stopped."));
    assert!(!dir.0.join("a/share/control.sock").exists());
    assert!(!dir.0.join("a/reader/control.sock").exists());
    reader.finish(0);
    share.finish(0);
    assert!(dir.ok("stop").starts_with("Stopped."));
    assert!(other.ok("status").contains("Foreground host"));
    other.ok("stop");
    separate.finish(0);
}

#[tokio::test]
async fn leave_cancels_pending_reads_only_for_the_selected_account() {
    let other = PrivateDir::new();
    let unrelated = other.spawn("reader");
    other.wait_status(ONE_READER);
    let before = other.ok("status");
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let owner = if attached {
            let host = dir.spawn("host");
            dir.wait_status("Foreground host");
            dir.ok("reader");
            host
        } else {
            dir.spawn("reader")
        };
        dir.wait_status(ONE_READER);
        let notice = tokio::net::UnixListener::bind(dir.0.join("reading")).unwrap();
        let mut read = dir.spawn("open fixture/pending");
        let _started = tokio::time::timeout(WAIT, notice.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(dir.spawn("leave other").finish(1).1.contains("Not joined"));
        assert!(!read.exited());
        dir.ok("leave fixture");
        if attached {
            let (out, err) = read.finish(1);
            assert!(out.is_empty() && err.contains("Not joined"));
            assert!(dir.ok("status").contains("Foreground host (idle)"));
            dir.ok("stop");
        } else {
            unknown(read);
        }
        owner.finish(0);
        assert!(dir.ok("status").starts_with("Stopped."));
        assert_eq!(other.ok("status"), before);
    }
    other.ok("stop");
    unrelated.finish(0);
}

#[test]
fn racing_starts_get_one_owner_and_one_conflict() {
    for operation in ["host", "reader", "fixture-share"] {
        let dir = PrivateDir::new();
        let mut first = dir.spawn(operation);
        let mut second = dir.spawn(operation);
        wait_until(|| first.exited() || second.exited());
        let (owner, loser) = if first.exited() {
            (second, first)
        } else {
            (first, second)
        };
        assert!(loser.finish(1).1.contains("conflict"));
        dir.ok("stop");
        owner.finish(0);
    }
}

#[test]
fn racing_a_host_and_reader_never_splits_ownership() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    let reader = dir.spawn("reader");
    dir.wait_status(ONE_READER);
    if dir.ok("status").contains("Foreground host") {
        reader.finish(0);
        dir.ok("stop");
        host.finish(0);
    } else {
        assert!(host.finish(1).1.contains("conflict"));
        dir.ok("stop");
        reader.finish(0);
    }
}

async fn receive_stop(server: &crate::control::Server) -> crate::control::StopReply {
    tokio::time::timeout(
        WAIT,
        server.serve(async |request| {
            assert!(matches!(request, Request::Command(STOP, [0])));
            Ok(Response::Stop)
        }),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn stop_requires_both_an_acknowledgement_and_endpoint_release() {
    for reply_only in [false, true] {
        let dir = PrivateDir::new();
        let root = dir.0.join("a");
        crate::control::directory(&root, true).unwrap().unwrap();
        let server = crate::control::Server::bind(&root.join("host")).unwrap();
        let client = dir.spawn("stop");
        let reply = receive_stop(&server).await;
        if reply_only {
            reply.acknowledge().await.unwrap();
            unknown(client);
            server.close().unwrap();
        } else {
            server.close().unwrap();
            drop(reply);
            unknown(client);
        }
    }
}

#[tokio::test]
async fn recovery_never_retries_a_live_stop_against_a_replacement_even_on_timeout() {
    for acknowledge in [true, false] {
        let dir = PrivateDir::new();
        let root = dir.0.join("a");
        let mut gate = crate::control::directory(&root, true).unwrap().unwrap();
        let server = crate::control::Server::bind(&root.join("host")).unwrap();
        let client = dir.spawn(RECOVER);
        let reply = receive_stop(&server).await;
        assert!(!gate.try_lock().unwrap());
        server.close().unwrap();

        let path = root.join("host/control.sock");
        drop(UnixListener::bind(&path).unwrap());
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        if acknowledge {
            reply.acknowledge().await.unwrap();
        }
        unknown(client);
        assert!(path.exists());
    }
}

#[tokio::test]
async fn leave_requires_an_acknowledgement_and_standalone_endpoint_release() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let root = dir.0.join("a");
        crate::control::directory(&root, true).unwrap().unwrap();
        let (owner, name) = if attached {
            (Owner::Host, "host")
        } else {
            (Owner::Standalone(Role::Reader), "reader")
        };
        let server = crate::control::Server::bind(&root.join(name)).unwrap();
        let sessions = Sessions::new(owner, Fixtures, false).unwrap();
        sessions
            .activate(Role::Reader, reader_input(PRIVATE).as_bytes(), None)
            .await
            .unwrap()
            .unwrap();
        let client = dir.spawn("leave fixture");
        let reply = tokio::time::timeout(
            WAIT,
            server.serve(async |request| {
                if let Request::Command(READER_ACTION, b"leave fixture") = request {
                    return Ok(Response::Stop);
                }
                sessions.handle(&root, request).await
            }),
        )
        .await
        .unwrap()
        .unwrap();
        if attached {
            server.close().unwrap();
            drop(reply);
            unknown(client);
            assert!(!root.join("reader").exists());
        } else {
            reply.acknowledge().await.unwrap();
            unknown(client);
            server.close().unwrap();
        }
    }
}

#[test]
fn a_role_flag_without_checked_details_is_not_a_status_report() {
    for reply in [&[0, 1, 0][..], &[0, 0, 1], &[0, 0, 2, 42], &[0, 1, 1, 0]] {
        assert!(matches!(
            Status::default().include(Owner::Host, reply),
            Err(Error::Unknown)
        ));
    }
}

#[test]
fn recovery_records_only_the_live_child_it_killed() {
    use std::os::unix::process::ExitStatusExt;

    let dir = PrivateDir::new();
    let spawn = || {
        Command::new("/bin/cat")
            .env_clear()
            .stdin(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut lost = spawn();
    lost.kill().unwrap();
    assert_eq!(lost.wait().unwrap().signal(), Some(Signal::KILL.as_raw()));
    assert!(crash::try_crash(&mut lost, Some(&dir.0)).is_err());
    assert!(fs::read_dir(&dir.0).unwrap().next().is_none());

    let mut victim = spawn();
    crash::try_crash(&mut victim, Some(&dir.0)).unwrap();
    let status = victim.try_wait().unwrap().unwrap();
    assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
    let marker = format!("crash-collective-{}", victim.id());
    assert!(dir.0.join(marker).is_file());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
}

#[test]
fn stop_sweeps_the_stale_reader_and_live_share_even_after_an_unsafe_host() {
    for (command, unsafe_host) in [("stop", false), (RECOVER, false), (RECOVER, true)] {
        let dir = PrivateDir::new();
        let reader = dir.spawn("reader");
        dir.wait_status(ONE_READER);
        let share = dir.spawn("fixture-share");
        dir.wait_status("Serving: 1 snapshot");
        reader.crash();
        let host = dir.0.join("a/host");
        if unsafe_host {
            crate::control::directory(&host, true).unwrap().unwrap();
            fs::write(host.join("control.sock"), b"keep").unwrap();
        }
        if command == "stop" || unsafe_host {
            unknown(dir.spawn(command));
        } else {
            assert_eq!(
                dir.ok(command),
                "Stopped. No host, readers, shares or peer listener. No automatic start.\n"
            );
        }
        assert_eq!(
            dir.0.join("a/reader/control.sock").exists(),
            command == "stop"
        );
        assert!(!dir.0.join("a/share/control.sock").exists());
        share.finish(0);
        if unsafe_host {
            assert_eq!(fs::read(host.join("control.sock")).unwrap(), b"keep");
        }
    }
}

#[test]
fn stale_unsafe_and_missing_leased_endpoints_never_imply_absence() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let path = dir.0.join("a/host/control.sock");
    fs::set_permissions(&path, Permissions::from_mode(0o660)).unwrap();
    let uncertain = || {
        for command in [
            "host",
            "status",
            "status --verbose",
            "leave fixture",
            "stop",
            "reader",
            "share town",
            "serve town",
            "unshare",
            "unserve",
        ] {
            unknown(dir.spawn(command));
        }
    };
    uncertain();
    unknown(dir.spawn(RECOVER));
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    fs::rename(&path, dir.0.join("saved")).unwrap();
    uncertain();
    unknown(dir.spawn(RECOVER));
    fs::rename(dir.0.join("saved"), &path).unwrap();
    host.crash(); // Leave a refused socket but no lease.
    uncertain();
    assert!(path.exists());
    assert!(!dir.0.join("a/reader").exists());
    assert!(!dir.0.join("a/share").exists());
}

#[test]
fn recovery_does_not_remove_leased_linked_or_non_private_crash_leftovers() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    host.crash();
    let owner = dir.0.join("a/host");
    let path = owner.join("control.sock");
    let mut lease = crate::control::directory(&owner, false).unwrap().unwrap();
    assert!(lease.try_lock().unwrap());
    unknown(dir.spawn(RECOVER));
    drop(lease);

    let alias = dir.0.join("alias");
    fs::hard_link(&path, &alias).unwrap();
    unknown(dir.spawn(RECOVER));
    fs::remove_file(&alias).unwrap();
    fs::rename(&path, &alias).unwrap();
    symlink(&alias, &path).unwrap();
    unknown(dir.spawn(RECOVER));
    assert!(path.is_symlink());
    fs::rename(&alias, &path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o660)).unwrap();
    unknown(dir.spawn(RECOVER));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o660
    );
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    fs::set_permissions(&owner, Permissions::from_mode(0o750)).unwrap();
    unknown(dir.spawn(RECOVER));
    assert!(path.exists());
}
