//! The ADR 0019 visitor uses only the installed executable and one public link.
//! Match the binary's override guard: never exercise the real account registry.
#![cfg(all(debug_assertions, any(target_os = "linux", target_os = "macos")))]

use std::fs;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{self, Child, Command, Stdio};
use std::time::{Duration, Instant};

use collective_object::Cid;

const WAIT: Duration = Duration::from_secs(6);
const PAGE: &[u8] = b"1890\n";

#[test]
fn visitor_opens_the_suggested_page_in_four_actions() {
    let mut librarian = Account::new("p");
    librarian.install();
    let town = librarian.home.join("town");
    fs::create_dir_all(town.join("archive")).unwrap();
    fs::write(town.join("page-07.txt"), PAGE).unwrap();
    fs::write(town.join("archive/other.txt"), b"unrelated").unwrap();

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
    librarian.enter(&mut serve, "y");

    let mut visitor = Account::new("r");
    visitor.install();
    let link = visitor.copy_link(&mut serve);
    let (root, address) = link
        .strip_prefix("collective://public/")
        .unwrap()
        .split_once("?draft=1&name=town&peer=")
        .unwrap();
    let root = Cid::from_text(root).unwrap();
    let address: SocketAddr = address.parse().unwrap();
    assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);

    let mut join = visitor.run(&["join", &link]);
    let joined = read_through(&mut join.stderr, "reader> ");
    for field in [
        "DRAFT PUBLIC | Standalone reader | Network: Direct (loopback only",
        &format!("\nJoined town at {root} (root verified).\n"),
        "Donated: 0 B | Announcing: no",
        "Peer listener: none | Serving: nothing",
    ] {
        assert!(joined.contains(field), "{joined}");
    }
    assert!(read_available(&mut join.stdout).is_empty());
    serve.expect_one_read();

    let suggested = joined
        .lines()
        .find_map(|line| line.strip_prefix("Try: "))
        .expect("the verified root must suggest a file without a listing");
    let path = suggested.strip_prefix("open ").unwrap();
    visitor.enter(&mut join, suggested);
    let receipt = read_through(&mut join.stderr, "reader> ");
    assert!(
        receipt.contains("Network: Direct (loopback only"),
        "{receipt}"
    );
    assert!(
        receipt.contains(&format!("\nVERIFIED {path} against {root} (5 B)\n")),
        "{receipt}"
    );
    assert_eq!(read_available(&mut join.stdout), PAGE);
    serve.expect_one_read();
    assert_eq!(
        visitor.actions,
        ["install", "copy link", "join", "open town/page-07.txt"]
    );

    // Control checks and teardown are not visitor inputs to the first read.
    visitor.stop("reader", join);
    let (status, _) = librarian.run(&["status"]).finish();
    assert!(status.contains("Owner: Standalone serve"), "{status}");
    assert!(
        status.contains(&format!("Peer listener: {address}")),
        "{status}"
    );
    librarian.stop("share", serve);
    assert!(TcpStream::connect_timeout(&address, WAIT).is_err());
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
        fs::copy(
            env!("CARGO_BIN_EXE_collective"),
            self.home.join("collective"),
        )
        .unwrap();
        self.actions.push("install".into());
    }

    fn copy_link(&mut self, publisher: &mut Running) -> String {
        let line = read_through(&mut publisher.stdout, "\n");
        self.actions.push("copy link".into());
        line.strip_suffix('\n').unwrap().to_owned()
    }

    fn run(&mut self, args: &[&str]) -> Running {
        let (stdout, out) = capture();
        let (stderr, err) = capture();
        self.actions.push(args[0].into());
        let child = Command::new(self.home.join("collective"))
            .args(args)
            .current_dir(&self.home)
            .env_clear()
            .env("HOME", &self.home)
            .env("COLLECTIVE_CONTROL_DIR", self.home.join("c"))
            .stdin(Stdio::piped())
            .stdout(out)
            .stderr(err)
            .spawn()
            .unwrap();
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

    fn stop(&mut self, role: &str, owner: Running) {
        let dir = self.home.join("c");
        let socket = dir.join(role).join("control.sock");
        let meta = fs::symlink_metadata(&socket).unwrap();
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.mode() & 0o777, 0o600);
        assert_eq!(fs::symlink_metadata(dir).unwrap().mode() & 0o777, 0o700);
        let (result, _) = self.run(&["stop"]).finish();
        assert!(result.starts_with("Stopped."), "{result}");
        let (extra, log) = owner.finish();
        assert!(extra.is_empty(), "{extra}");
        assert!(!log.contains("Peer read:"), "{log}");
        assert!(!socket.try_exists().unwrap());
    }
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
    fn expect_one_read(&mut self) {
        // The publisher logs before replying, and the prompt follows the reply.
        let log = String::from_utf8(read_available(&mut self.stderr)).unwrap();
        assert_eq!(log.matches("Peer read:").count(), 1, "{log}");
    }

    fn finish(mut self) -> (String, String) {
        let mut out = String::new();
        let mut err = String::new();
        self.stdout.read_to_string(&mut out).unwrap();
        self.stderr.read_to_string(&mut err).unwrap();
        let status = self.child.wait().unwrap();
        assert!(status.success(), "{status}: {err}");
        (out, err)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            self.child.wait().unwrap();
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
