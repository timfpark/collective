use std::fs;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use collective_runtime::Clock;
use collective_transport::TransportError::TimedOut;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpSocket;
use tokio::time::timeout;

use super::super::super::{conformance::Counts, fixture, preflight, workspace};
use super::network::Bound;
use super::*;

const HEAD: &str = "1234567890abcdef1234567890abcdef12345678";
const LIMIT: usize = 32768;
const ROUTE: Route = Route {
    responder: SocketAddrV4::new(Ipv4Addr::new(192, 168, 12, 2), 51234),
    reader: Ipv4Addr::new(192, 168, 12, 3),
};

/// Record the authorized route, but never pass it to a socket. Even the
/// wrong-source case dials only the live numeric loopback listener.
#[derive(Default)]
struct Lab {
    attempts: Mutex<Vec<Role>>,
    listener: Mutex<Option<SocketAddrV4>>,
    wrong_source: bool,
    interface_changed: AtomicBool,
}

impl Lab {
    fn local(self: &Arc<Self>, role: Role) -> Local {
        Local {
            role,
            revision: HEAD,
            build: if role == Role::Responder {
                [1; 32]
            } else {
                [2; 32]
            },
            network: self.clone(),
        }
    }
}

impl Network for Lab {
    fn interface(&self, plan: &Plan, role: Role) -> Result<NonZeroU32> {
        let (name, index) = match role {
            Role::Responder => ("en-test", 1),
            Role::Reader => ("eth-test", 2),
        };
        if plan.host(role).interface != name || plan.mask() != Ipv4Addr::new(255, 255, 255, 0) {
            return Err(Rejected);
        }
        let changed = self.interface_changed.load(Ordering::Relaxed);
        Ok(NonZeroU32::new(index + u32::from(changed)).unwrap())
    }

    fn bind(&self, route: Route, role: Role, index: NonZeroU32) -> Result<Bound> {
        assert!(route == ROUTE);
        assert_eq!(index.get(), if role == Role::Responder { 1 } else { 2 });
        self.attempts.lock().unwrap().push(role);
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let mut listener = self.listener.lock().unwrap();
        if role == Role::Responder {
            let SocketAddr::V4(address) = socket.local_addr().unwrap() else {
                panic!()
            };
            assert!(listener.replace(address).is_none());
        }
        let responder = listener.expect("no dial before the one bind");
        assert_eq!(*responder.ip(), Ipv4Addr::LOCALHOST);
        let reader = if role == Role::Responder && self.wrong_source {
            ROUTE.reader
        } else {
            Ipv4Addr::LOCALHOST
        };
        Ok(Bound {
            socket,
            route: Route { responder, reader },
        })
    }
}

fn plan(limit: usize) -> Value {
    let start = now().unwrap().as_secs() - 1;
    json!({
        "revision": HEAD,
        "mac": {"role":"responder", "build_sha256":"01".repeat(32), "interface":"en-test", "ip":ROUTE.responder.ip()},
        "linux": {"role":"reader", "build_sha256":"02".repeat(32), "interface":"eth-test", "ip":ROUTE.reader},
        "prefix":24, "port":ROUTE.responder.port(), "scope":"public-direct", "route":"linux-to-mac-tcp-tls13",
        "fixture":"r1-public-page-v1", "attempts":1, "setup_secs":5, "http_secs":5,
        "start_utc":start, "end_utc":start+60, "max_tcp_bytes":limit,
    })
}

fn handoff(from: &Path, to: &Path, file: &str) {
    assert!(!to.join(file).exists());
    fs::copy(from.join(file), to.join(file)).unwrap();
}

fn approval(dir: &Path) -> Value {
    let pin = |name: &str| -> String {
        let bytes = fs::read(dir.join(name)).unwrap();
        preflight::sha256(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    json!({"issue":234, "authorized":true, "mac_consents":true, "linux_consents":true,
        "plan_sha256":pin("lan-plan"), "responder_sha256":pin("lan-responder"), "reader_sha256":pin("lan-reader")})
}

struct Site {
    dir: TempDir,
    run: Run,
    pending: Pending,
    gate: Arc<Gate>,
}

impl Site {
    fn release(dir: TempDir, run: Run, pending: Pending, local: Local) -> Self {
        let grant = Grant::checked(dir.path(), &local).unwrap();
        let gate = Gate::release(dir.path(), local, &pending, grant, Traffic::default()).unwrap();
        Self {
            dir,
            run,
            pending,
            gate,
        }
    }

    async fn attempt(self) -> (Run, Result<()>) {
        let Self {
            dir,
            mut run,
            pending,
            gate,
        } = self;
        let traffic = gate.traffic.clone();
        let result = bounded_for(
            dir.path(),
            gate.grant.plan.remaining().unwrap(),
            exchange(&mut run, pending, gate),
        )
        .await;
        traffic.report(run.role);
        let result = run.finish(result);
        assert!(
            run.listener
                .as_ref()
                .is_none_or(|listener| listener.upgrade().is_none())
        );
        assert_eq!(run.tasks.active_tasks(), 0);
        assert_eq!(run.socket.available_permits(), 1);
        assert_eq!(run.slots.available_permits(), 1);
        (run, result)
    }
}

fn prepare_pair(lab: &Arc<Lab>, limit: usize) -> [(TempDir, Run, Pending); 2] {
    let mac = workspace().unwrap();
    let linux = workspace().unwrap();
    publish(mac.path(), "lan-plan", &plan(limit)).unwrap();
    handoff(mac.path(), linux.path(), "lan-plan");
    let stage = |dir: &Path, role| {
        let local = lab.local(role);
        let run = Run::new(role);
        let (plan, ..) = Plan::load(dir, &local).unwrap();
        let pending = prepare(&run, dir, &local, &plan).unwrap();
        (run, pending)
    };
    let (server, first) = stage(mac.path(), Role::Responder);
    handoff(mac.path(), linux.path(), "lan-responder");
    let (reader, second) = stage(linux.path(), Role::Reader);
    handoff(linux.path(), mac.path(), "lan-reader");
    [(mac, server, first), (linux, reader, second)]
}

fn release_pair(lab: &Arc<Lab>, limit: usize) -> (Site, Site) {
    let [(mac, server, first), (linux, reader, second)] = prepare_pair(lab, limit);
    let approved = approval(mac.path());
    for (dir, role) in [(&mac, Role::Responder), (&linux, Role::Reader)] {
        publish(dir.path(), "lan-approval", &approved).unwrap();
        preflight(dir.path(), &lab.local(role)).unwrap();
    }
    let linux = Site::release(linux, reader, second, lab.local(Role::Reader));
    handoff(linux.dir.path(), mac.path(), "lan-go");
    let mac = Site::release(mac, server, first, lab.local(Role::Responder));
    assert!(lab.attempts.lock().unwrap().is_empty());
    (mac, linux)
}

#[tokio::test]
async fn preflight_requires_the_exact_two_builds_plan_and_fresh_public_material() {
    let lab = Arc::new(Lab::default());
    let local = lab.local(Role::Responder);
    let [(mac, _, _), _] = prepare_pair(&lab, LIMIT);
    let dir = mac.path();
    let original: Value = read(dir, "lan-plan").unwrap();
    for (path, value) in [
        ("/revision", json!("a".repeat(40))),
        ("/mac/build_sha256", json!("03".repeat(32))),
        ("/mac/role", json!("reader")),
        ("/linux/role", json!("responder")),
        ("/mac/interface", json!("other")),
        ("/linux/interface", json!("")),
        ("/mac/ip", json!("0.0.0.0")),
        ("/mac/ip", json!("localhost")),
        ("/linux/ip", json!("127.0.0.1")),
        ("/linux/ip", json!("192.0.2.2")),
        ("/linux/ip", json!("192.168.12.255")),
        ("/linux/ip", json!("192.168.13.3")),
        ("/linux/ip", json!(ROUTE.responder.ip())),
        ("/prefix", json!(0)),
        ("/port", json!(0)),
        ("/scope", json!("private")),
        ("/route", json!("loopback-tcp-tls13-assigned-port")),
        ("/fixture", json!("other")),
        ("/attempts", json!(2)),
        ("/setup_secs", json!(6)),
        ("/http_secs", json!(9)),
        ("/end_utc", json!(u64::MAX)),
        ("/max_tcp_bytes", json!(65538)),
        ("/max_tcp_bytes", json!(0)),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(path).unwrap() = value;
        fs::write(dir.join("lan-plan"), changed.to_string()).unwrap();
        assert!(Plan::load(dir, &local).is_err(), "{path}");
    }
    let mut expired = original.clone();
    expired["start_utc"] = json!(1);
    expired["end_utc"] = json!(61);
    fs::write(dir.join("lan-plan"), expired.to_string()).unwrap();
    assert!(matches!(Plan::load(dir, &local), Err(TimedOut)));
    fs::write(dir.join("lan-plan"), original.to_string()).unwrap();
    let approved = approval(dir);
    publish(dir, "permission", &approved).unwrap();
    assert!(preflight(dir, &local).is_err());
    std::os::unix::fs::symlink("permission", dir.join("lan-approval")).unwrap();
    assert!(preflight(dir, &local).is_err());
    fs::remove_file(dir.join("lan-approval")).unwrap();
    for field in [
        "issue",
        "authorized",
        "linux_consents",
        "mac_consents",
        "plan_sha256",
        "responder_sha256",
        "reader_sha256",
    ] {
        let mut bad = approved.clone();
        bad[field] = match field {
            "issue" => json!(592),
            name if name.ends_with("sha256") => json!("ab".repeat(32)),
            _ => json!(false),
        };
        publish(dir, "lan-approval", &bad).unwrap();
        assert!(preflight(dir, &local).is_err());
        fs::remove_file(dir.join("lan-approval")).unwrap();
    }
    for (file, path) in [
        ("lan-responder", "/root/0"),
        ("lan-responder", "/adapter/0"),
        ("lan-reader", "/identity/build/0"),
    ] {
        let bytes = fs::read(dir.join(file)).unwrap();
        let mut changed: Value = read(dir, file).unwrap();
        let value = changed.pointer_mut(path).unwrap();
        *value = json!(value.as_u64().unwrap() ^ 1);
        fs::write(dir.join(file), changed.to_string()).unwrap();
        publish(dir, "lan-approval", &approval(dir)).unwrap();
        assert!(preflight(dir, &local).is_err());
        fs::remove_file(dir.join("lan-approval")).unwrap();
        fs::write(dir.join(file), bytes).unwrap();
    }
    assert!(!dir.join("lan-checked").exists());
    assert!(lab.attempts.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_local_release_without_the_other_operator_expires_offline() {
    let lab = Arc::new(Lab::default());
    let (mac, linux) = release_pair(&lab, LIMIT);
    fs::remove_file(mac.dir.path().join("lan-go")).unwrap();
    let expire = async {
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(61)).await;
    };
    let (server, reader, ()) = tokio::join!(mac.attempt(), linux.attempt(), expire);
    for (run, result) in [server, reader] {
        assert_eq!(result, Err(TimedOut));
        assert!(run.listener.is_none());
        assert_eq!(*run.evidence.counts.lock().unwrap(), Counts::default());
    }
    assert!(lab.attempts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn late_change_withdrawal_replay_or_spent_grant_never_reaches_either_socket() {
    let (other_mac, other_linux) = release_pair(&Arc::new(Lab::default()), LIMIT);
    for fault in ["plan", "approval", "replay", "interface", "used", "stop"] {
        let lab = Arc::new(Lab::default());
        let (mac, linux) = release_pair(&lab, LIMIT);
        // Supply the real partner signature to isolate each final local check.
        publish(linux.dir.path(), "lan-ready", &mac.gate.release).unwrap();
        for site in [mac, linux] {
            let dir = site.dir.path();
            match fault {
                "plan" => {
                    let mut changed: Value = read(dir, "lan-plan").unwrap();
                    changed["port"] = json!(51235);
                    fs::write(dir.join("lan-plan"), changed.to_string()).unwrap();
                }
                "approval" => fs::remove_file(dir.join("lan-approval")).unwrap(),
                "replay" => {
                    let (file, other) = if site.run.role == Role::Reader {
                        ("lan-ready", &other_mac)
                    } else {
                        ("lan-go", &other_linux)
                    };
                    fs::write(
                        dir.join(file),
                        serde_json::to_vec(&other.gate.release).unwrap(),
                    )
                    .unwrap();
                }
                "interface" => lab.interface_changed.store(true, Ordering::Relaxed),
                "used" => publish(dir, "lan-used", &site.gate.grant.id).unwrap(),
                "stop" => preflight::stop(dir).unwrap(),
                _ => unreachable!(),
            }
            let (run, result) = timeout(Duration::from_secs(2), site.attempt())
                .await
                .unwrap();
            assert!(result.is_err(), "{fault}");
            assert!(run.listener.is_none());
            assert_eq!(*run.evidence.counts.lock().unwrap(), Counts::default());
        }
        assert!(lab.attempts.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn one_pinned_read_or_no_http_on_wrong_source_wrong_live_peer_or_tls_limit() {
    for case in ["success", "source", "reader", "responder", "budget"] {
        let lab = Arc::new(Lab {
            wrong_source: case == "source",
            ..Lab::default()
        });
        let cap = if case == "budget" { 1024 } else { LIMIT };
        let (mut mac, mut linux) = release_pair(&lab, cap);
        for site in [&mut mac, &mut linux] {
            if site.run.role.name() == case {
                site.pending.identity.sign =
                    fixture::credential(site.run.clock.now().saturating_add(fixture::LIFETIME)).1;
            }
        }
        let mac_traffic = mac.gate.traffic.clone();
        let linux_traffic = linux.gate.traffic.clone();
        let source = mac.dir.path().to_owned();
        let destination = linux.dir.path().to_owned();
        let transfer = async {
            wait_for(&source, "lan-ready").await.unwrap();
            handoff(&source, &destination, "lan-ready");
        };
        let ((server, served), (reader, received), ()) = timeout(Duration::from_secs(8), async {
            tokio::join!(mac.attempt(), linux.attempt(), transfer)
        })
        .await
        .unwrap();
        assert!(*lab.attempts.lock().unwrap() == [Role::Responder, Role::Reader]);
        let a = server.evidence.counts.lock().unwrap();
        let b = reader.evidence.counts.lock().unwrap();
        assert_eq!(
            (a.dials, a.accepts, b.dials, b.connected, b.accepts),
            (0, 1, 1, 1, 0)
        );
        let mac = mac_traffic.0.lock().unwrap();
        let linux = linux_traffic.0.lock().unwrap();
        assert!(mac.sent + linux.sent <= cap);
        assert!(mac.received <= linux.sent && linux.received <= mac.sent);
        assert_eq!(mac.exceeded || linux.exceeded, case == "budget");
        if case == "success" {
            served.unwrap();
            received.unwrap();
            assert!(server.authenticated.is_some() && reader.authenticated.is_some());
            assert_eq!((a.dispatches, b.dispatches), (1, 0));
            assert_eq!(
                (a.request_bytes, a.reply_bytes),
                (b.request_bytes, b.reply_bytes)
            );
            assert!(linux.sent > a.request_bytes && mac.sent > a.reply_bytes);
        } else {
            assert!(served.is_err() && received.is_err(), "{case}");
            assert!(server.authenticated.is_none() && reader.authenticated.is_none());
            for counts in [&a, &b] {
                assert_eq!(
                    (
                        counts.write_attempts,
                        counts.request_bytes,
                        counts.reply_bytes,
                        counts.dispatches
                    ),
                    (0, 0, 0, 0)
                );
            }
        }
    }
}

#[tokio::test]
async fn withdrawal_or_expiry_while_listening_releases_the_only_listener() {
    for expire in [false, true] {
        let lab = Arc::new(Lab::default());
        let (mac, _linux) = release_pair(&lab, LIMIT);
        let dir = mac.dir.path().to_owned();
        let end = async {
            wait_for(&dir, "lan-ready").await.unwrap();
            if expire {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(61)).await;
                tokio::time::resume();
            } else {
                preflight::stop(&dir).unwrap();
            }
        };
        let ((run, result), ()) = timeout(Duration::from_secs(70), async {
            tokio::join!(mac.attempt(), end)
        })
        .await
        .unwrap();
        assert_eq!(result, Err(if expire { TimedOut } else { Cancelled }));
        assert!(*lab.attempts.lock().unwrap() == [Role::Responder]);
        assert!(run.listener.is_some());
        assert_eq!(*run.evidence.counts.lock().unwrap(), Counts::default());
    }
}
