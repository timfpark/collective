use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt};
use std::path::{Path, PathBuf};
use std::process::{self, Stdio};
use std::sync::OnceLock;

use collective_object::Cid;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

use super::relay::Relay;
use crate::{ABSENT, DIRECTORY, Failure, Fixture, Observation, PAGE, SIBLING, Step};

#[path = "../../../collective-cli/tests/support/profile.rs"]
mod profile;

/// Both visits use the same artifact and produce one nested build timing.
pub fn binary() -> &'static Path {
    static BINARY: OnceLock<PathBuf> = OnceLock::new();
    BINARY.get_or_init(resolve_binary)
}

/// Cargo only provides CARGO_BIN_EXE_* for the package under test. Ask for
/// the actual artifact (including custom target directories), never search PATH.
fn resolve_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("COLLECTIVE_BIN") {
        return fs::canonicalize(path).expect("cannot locate COLLECTIVE_BIN");
    }
    if let Some(dir) = std::env::var_os("COLLECTIVE_DX_CHILDREN") {
        fs::write(Path::new(&dir).join("nested-build"), []).unwrap();
    }
    let output = process::Command::new(env!("CARGO"))
        .args([
            "build",
            "--locked",
            "-p",
            "collective-cli",
            "--bin",
            "collective",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(Stdio::inherit())
        .output()
        .unwrap();
    assert!(output.status.success(), "could not build collective");
    for line in str::from_utf8(&output.stdout).unwrap().lines() {
        let message: serde_json::Value = serde_json::from_str(line).unwrap();
        if message["reason"] == "compiler-artifact" && message["target"]["name"] == "collective" {
            assert_eq!(message["profile"]["debug_assertions"], true);
            return PathBuf::from(message["executable"].as_str().unwrap());
        }
    }
    panic!("missing collective build artifact");
}

struct Account<'a> {
    binary: &'a Path,
    home: PathBuf,
}

impl<'a> Account<'a> {
    fn new(binary: &'a Path, role: char) -> Self {
        // Keep the control socket path within macOS's Unix socket limit.
        let home = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("cp{}-{role}", process::id()));
        fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
        Self { binary, home }
    }

    fn spawn(&self, args: &[&str]) -> Child {
        let child = Command::from(profile::command(self.binary))
            .args(args)
            .current_dir(&self.home)
            .env("HOME", &self.home)
            .env("COLLECTIVE_CONTROL_DIR", self.home.join("c"))
            .kill_on_drop(true)
            .spawn()
            .expect("could not run collective");
        profile::expect_profile(child.id().unwrap());
        child
    }

    async fn publish(&self, fixture: &Fixture) -> (Child, SocketAddr) {
        // Verify the override with read-only commands before starting any
        // session: a release build would ignore it and use the real account.
        let control = self.home.join("c");
        fs::write(&control, b"not a directory").unwrap();
        let invalid = self.spawn(&["status"]).wait_with_output().await.unwrap();
        assert!(
            invalid.status.code() == Some(1) && invalid.stdout.is_empty(),
            "COLLECTIVE_BIN must support isolated control directories (debug build)"
        );
        fs::remove_file(control).unwrap();
        assert!(
            finish(self.spawn(&["status"]))
                .await
                .starts_with(b"Stopped.")
        );

        for (path, bytes) in &fixture.files {
            let file = self.home.join("town").join(path);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, bytes).unwrap();
        }
        let mut publisher = self.spawn(&["serve", "./town"]);
        let review = through(publisher.stderr.as_mut().unwrap(), "[y/N] ").await;
        assert!(review.contains("Standalone share"), "{review}");
        let socket = self.home.join("c/share/control.sock");
        assert!(
            fs::symlink_metadata(socket).is_ok_and(|m| m.file_type().is_socket()),
            "COLLECTIVE_BIN must be a debug build with private control directories"
        );
        publisher
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"y\n")
            .await
            .unwrap();
        let link = through(publisher.stdout.as_mut().unwrap(), "\n").await;
        let (root, address) = link
            .strip_prefix("collective://public/")
            .and_then(|link| link.strip_suffix('\n'))
            .and_then(|link| link.split_once("?draft=1&name=town&peer="))
            .expect("expected public draft link");
        assert_eq!(
            root,
            fixture.path[0].to_text(),
            "publisher root CID mismatch"
        );
        eprintln!("town-history-v1: direct, seed 1000, root {root}");
        let address: SocketAddr = address.parse().unwrap();
        assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        (publisher, address)
    }

    async fn join(&self, root: &Cid, relay: &Relay) -> Child {
        let link = format!(
            "collective://public/{root}?draft=1&name=town&peer={}",
            relay.address()
        );
        let mut child = self.spawn(&["join", &link]);
        let notice = through(child.stderr.as_mut().unwrap(), "reader> ").await;
        assert!(notice.contains("Standalone reader"), "{notice}");
        assert!(
            notice.contains(&format!("Joined town at {root} (root verified).")),
            "{notice}"
        );
        child
    }

    async fn read(&self, step: Step, root: &Cid) -> Result<Vec<u8>, Failure> {
        let (verb, path) = match step {
            Step::List => ("ls", DIRECTORY),
            Step::OfflineAbsent => ("open", ABSENT),
            Step::OfflineMiss => ("open", SIBLING),
            _ => ("open", PAGE),
        };
        let target = format!("town/{path}");
        let out = self
            .spawn(&[verb, &target])
            .wait_with_output()
            .await
            .unwrap();
        let log = String::from_utf8(out.stderr).unwrap();
        let source = match step {
            Step::Repeat | Step::OfflineHit | Step::OfflineAbsent => "Local cache; 0 peer requests",
            _ => "Network: Direct (loopback only; not anonymous)",
        };
        assert!(log.contains(source), "{step:?}: {log}");
        if out.status.success() {
            if verb == "open" {
                let receipt = format!("VERIFIED {target} against {root} ({} B)", out.stdout.len());
                assert!(log.contains(&receipt), "{step:?}: {log}");
            }
            return Ok(out.stdout);
        }
        assert!(out.stdout.is_empty(), "{step:?}: emitted bytes on failure");
        assert!(
            !log.contains("VERIFIED") && log.contains(&format!("Edition: {root}")),
            "{log}"
        );
        let integrity = "Integrity failure: peer bytes did not match the CID; discarded.";
        match out.status.code() {
            Some(3) if log.contains("No such name in the verified directory.") => {
                Err(Failure::NameAbsent)
            }
            Some(6) if log.contains(integrity) => Err(Failure::Integrity),
            Some(4) if log.contains("Unavailable from peers: unreachable.") => {
                Err(Failure::Unreachable)
            }
            status => panic!("{step:?}: unexpected exit {status:?}: {log}"),
        }
    }

    async fn compare(
        &self,
        step: Step,
        expected: &Observation,
        result: Result<Vec<u8>, Failure>,
        relay: &Relay,
    ) {
        let traffic = relay.take(step);
        let out = self
            .spawn(&["status", "--verbose"])
            .wait_with_output()
            .await
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let status = String::from_utf8(out.stderr).unwrap();
        let cache_bytes = status
            .lines()
            .find_map(|s| s.strip_prefix("Cache: "))
            .and_then(|s| s.split_once(" B used"))
            .and_then(|(n, _)| n.parse().ok())
            .expect("missing reader cache usage");
        let actual = Observation {
            result,
            traffic,
            cache_bytes,
        };
        expected
            .compare(step, &actual)
            .unwrap_or_else(|e| panic!("{e}"));
    }
}

impl Drop for Account<'_> {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.home).unwrap();
    }
}

async fn through(stream: &mut (impl AsyncRead + Unpin), suffix: &str) -> String {
    let mut bytes = Vec::new();
    let mut buf = [0; 1024];
    while !bytes.ends_with(suffix.as_bytes()) {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(
            n != 0,
            "EOF waiting for {suffix:?}: {}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(
            bytes.len() + n <= 16 * 1024,
            "oversized output waiting for {suffix:?}"
        );
        bytes.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(bytes).unwrap()
}

async fn finish(child: Child) -> Vec<u8> {
    let out = child.wait_with_output().await.unwrap();
    assert!(
        out.status.success(),
        "{}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[tokio::test]
async fn membership_trial_matches_simulation_and_leaves_the_publisher_running() {
    let binary = binary();
    let fixture = Fixture::new();
    let owner = Account::new(binary, 'm');
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (publisher, address) = owner.publish(&fixture).await;
        super::membership::check(&fixture, address).await;
        let shares = finish(owner.spawn(&["shares"])).await;
        assert!(
            str::from_utf8(&shares)
                .unwrap()
                .contains(&fixture.path[0].to_text())
        );
        finish(owner.spawn(&["unserve"])).await;
        assert!(finish(publisher).await.is_empty());
    })
    .await
    .expect("membership parity timed out");
}

pub async fn check(binary: &Path, fixture: &Fixture, expected: &[(Step, Observation)]) {
    let source = Account::new(binary, 'p');
    let client = Account::new(binary, 'r');
    let (publisher, address) = source.publish(fixture).await;
    let mut publisher = Some(publisher);
    let root = &fixture.path[0];
    let relay = Relay::bind(address).await;
    let workflow = async {
        let mut reader = None;
        for (step, sample) in expected {
            let result = if *step == Step::Join {
                if let Some(previous) = reader.take() {
                    // Closing prompt stdin ends the previous reader and its cache.
                    assert!(finish(previous).await.is_empty());
                }
                reader = Some(client.join(root, &relay).await);
                Ok(Vec::new())
            } else {
                if *step == Step::BadReply {
                    relay.requests.corrupt_next(&fixture.path[3]);
                }
                if *step == Step::OfflineHit {
                    finish(source.spawn(&["unserve"])).await;
                    assert!(finish(publisher.take().unwrap()).await.is_empty());
                }
                client.read(*step, root).await
            };
            client.compare(*step, sample, result, &relay).await;
        }
        assert!(finish(reader.unwrap()).await.is_empty());
    };
    tokio::join!(relay.serve(), workflow);
}
