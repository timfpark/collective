use std::fs;
use std::net::SocketAddrV4;

use collective_http::LoopbackTcpDialer;
use collective_runtime::CancellationToken;
use collective_transport::StreamDialer;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

use super::super::{bounded, conformance::Counts, preflight::stop, release, workspace};
use super::*;

const BUILD: Fingerprint = [1; 32];

fn pair() -> (TempDir, Run, Prepared, Run, Prepared) {
    let work = workspace().unwrap();
    let responder = Run::new(Role::Responder);
    let reader = Run::new(Role::Reader);
    let server = responder.prepare(work.path(), BUILD).unwrap();
    let client = reader.prepare(work.path(), BUILD).unwrap();
    Permit::prepare(work.path(), BUILD).unwrap();
    (work, responder, server, reader, client)
}

fn no_application(run: &Run) {
    let counts = run.evidence.counts.lock().unwrap();
    assert_eq!(counts.write_attempts, 0);
    assert_eq!(counts.request_bytes, 0);
    assert_eq!(counts.reply_bytes, 0);
    assert_eq!(counts.dispatches, 0);
    assert!(run.authenticated.is_none());
}

#[tokio::test]
async fn preflight_and_both_roles_reject_ineligible_fixtures_before_socket_io() {
    for (field, replacement) in [
        ("missing", Value::Null),
        ("/operator", json!(false)),
        ("/participants", json!(false)),
        ("expired", json!(1)),
        ("future", json!(now().unwrap().as_secs() + 600)),
        ("/end", json!(u64::MAX)),
        ("/scope", json!("private")),
        ("/route", json!("relay")),
        ("/endpoint", json!("192.0.2.1")),
        ("/reader/role", json!("responder")),
        ("/responder/key", Value::from(vec![8; 32])),
        ("/reader/name", Value::from(vec![9; 32])),
        ("/reader/build", Value::from(vec![2; 32])),
        ("/fixture", json!("different")),
        ("/attempts", json!(2)),
        ("/request_bytes", json!(0)),
        ("/reply_bytes", json!(usize::MAX)),
    ] {
        let (work, mut responder, server, mut reader, client) = pair();
        let dir = work.path();
        let mut permission: Value = read(dir, "permission").unwrap();
        match field {
            "missing" => fs::remove_file(dir.join("permission")).unwrap(),
            "expired" | "future" => {
                let span =
                    permission["end"].as_u64().unwrap() - permission["start"].as_u64().unwrap();
                permission["end"] = json!(replacement.as_u64().unwrap() + span);
                permission["start"] = replacement;
            }
            _ => *permission.pointer_mut(field).unwrap() = replacement,
        }
        if field != "missing" {
            fs::write(
                dir.join("permission"),
                serde_json::to_vec(&permission).unwrap(),
            )
            .unwrap();
        }
        assert!(
            matches!(Permit::preflight(dir, BUILD), Err(Rejected)),
            "{field}"
        );
        assert_eq!(release(dir, BUILD), Err(Rejected));
        // Even bypassing the controller with a matching release cannot arm a role.
        publish(dir, "start", &permission).unwrap();
        assert_eq!(responder.exchange(dir, server).await, Err(Rejected));
        assert_eq!(reader.exchange(dir, client).await, Err(Rejected));
        assert!(!dir.join("ready").exists());
        for run in [responder, reader] {
            assert!(run.listener.is_none());
            assert_eq!(*run.evidence.counts.lock().unwrap(), Counts::default());
        }
    }
    eprintln!("preflight refusals: no listener, dial, HTTP bytes or dispatch");
}

#[tokio::test]
async fn only_the_pinned_responder_can_select_one_loopback_port_and_tls_identity() {
    let (work, _, server, _, _) = pair();
    let dir = work.path();
    assert!(Permit::preflight(dir, [2; 32]).is_err());
    let permit = Permit::preflight(dir, BUILD).unwrap();
    let ready = |ip, port| {
        Ready::new(
            SocketAddrV4::new(ip, port),
            vec![1],
            vec![2],
            &permit,
            &server.sign,
        )
        .unwrap()
    };
    // These are offline records only. No socket is opened, even for a
    // correctly signed record with a disallowed destination.
    assert!(
        ready(Ipv4Addr::new(192, 0, 2, 42), 42000)
            .endpoint(&permit)
            .is_err()
    );
    assert!(ready(Ipv4Addr::LOCALHOST, 0).endpoint(&permit).is_err());
    let mut changed = ready(Ipv4Addr::LOCALHOST, 42000);
    assert!(changed.endpoint(&permit).is_ok());
    changed.address.set_port(42001);
    assert!(changed.endpoint(&permit).is_err());
    let mut changed = ready(Ipv4Addr::LOCALHOST, 42000);
    changed.adapter.push(3);
    assert!(changed.endpoint(&permit).is_err());
    let mut changed = ready(Ipv4Addr::LOCALHOST, 42000);
    changed.root.push(4);
    assert!(changed.endpoint(&permit).is_err());
}

#[tokio::test]
async fn one_complete_reply_survives_close_and_wrong_caller_sends_no_http() {
    for wrong in [false, true] {
        let (work, mut responder, server, mut reader, mut client) = pair();
        let dir = work.path();
        release(dir, BUILD).unwrap();
        assert_eq!(release(dir, BUILD), Err(Rejected));
        if wrong {
            client.sign =
                fixture::credential(reader.clock.now().saturating_add(fixture::LIFETIME)).1;
        }
        let (serve, read) = tokio::join!(
            responder.exchange(dir, server),
            reader.exchange(dir, client)
        );
        let serve = responder.finish(serve);
        let read = reader.finish(read);
        assert_eq!(reader.evidence.counts.lock().unwrap().dials, 1);
        assert_eq!(responder.evidence.counts.lock().unwrap().accepts, 1);
        if wrong {
            assert_eq!(serve, Err(Rejected));
            assert_eq!(read, Err(TransportError::Unreachable));
            no_application(&responder);
            no_application(&reader);
        } else {
            serve.unwrap();
            read.unwrap();
            let sent = responder.evidence.counts.lock().unwrap();
            let received = reader.evidence.counts.lock().unwrap();
            assert_eq!(sent.dispatches, 1);
            assert_eq!(sent.request_bytes, received.request_bytes);
            assert_eq!(sent.reply_bytes, received.reply_bytes);
            assert!(sent.request_bytes > fixture::REQUEST.len() && sent.reply_bytes > REPLY.len());
        }
    }
}

#[tokio::test]
async fn stopping_before_release_cancels_both_roles_and_prevents_late_start() {
    let work = workspace().unwrap();
    let dir = work.path();
    let mut responder = Run::new(Role::Responder);
    let mut reader = Run::new(Role::Reader);
    let abort = async {
        wait_for(dir, "reader").await.unwrap();
        Permit::prepare(dir, BUILD).unwrap();
        stop(dir).unwrap();
        assert_eq!(release(dir, BUILD), Err(TransportError::Cancelled));
    };
    let (serve, read, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            bounded(dir, responder.participate(dir, BUILD)),
            bounded(dir, reader.participate(dir, BUILD)),
            abort
        )
    })
    .await
    .unwrap();
    for (run, result) in [(responder, serve), (reader, read)] {
        assert_eq!(run.finish(result), Err(TransportError::Cancelled));
        assert_eq!(*run.evidence.counts.lock().unwrap(), Counts::default());
    }
    assert!(!dir.join("ready").exists());
}

#[tokio::test]
async fn stop_while_accepting_and_timeout_in_tls_release_every_resource() {
    for cancel in [true, false] {
        let (work, mut responder, server, _, _) = pair();
        let dir = work.path();
        release(dir, BUILD).unwrap();
        let counts = responder.evidence.counts.clone();
        let interrupt = async {
            wait_for(dir, "ready").await.unwrap();
            if cancel {
                stop(dir).unwrap();
            } else {
                let permit = Permit::preflight(dir, BUILD).unwrap();
                let ready: Ready = read(dir, "ready").unwrap();
                let target = ready.endpoint(&permit).unwrap();
                let mut idle = LoopbackTcpDialer
                    .dial(&target.descriptor, CancellationToken::new())
                    .await
                    .unwrap()
                    .compat();
                while counts.lock().unwrap().accepts == 0 {
                    tokio::task::yield_now().await;
                }
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(6)).await;
                tokio::time::resume();
                assert_eq!(idle.read(&mut [0]).await.unwrap(), 0);
            }
        };
        let (result, ()) = timeout(Duration::from_secs(12), async {
            tokio::join!(bounded(dir, responder.exchange(dir, server)), interrupt)
        })
        .await
        .unwrap();
        let expected = if cancel {
            TransportError::Cancelled
        } else {
            TimedOut
        };
        assert_eq!(responder.finish(result), Err(expected));
        no_application(&responder);
    }
}
