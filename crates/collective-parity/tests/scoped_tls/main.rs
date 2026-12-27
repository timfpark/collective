//! Non-shipping ADR 0022 checks. Neither side has a network dialer.

mod binding;
mod harness;
mod tls;

use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};
use std::time::Duration;

use collective_runtime::{CancellationToken, Clock, DurationNs};
use collective_transport::{
    ClientIdentity, ClientRole, ContactScope, EndpointDescriptor, PeerId, ServingRole,
    SessionTarget, TransportError, TransportKind,
};
use rcgen::CertificateParams;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

use TransportError::{Cancelled, Rejected, TimedOut};
use binding::Sign;
use harness::{Harness, OPEN, REPLY};

async fn succeeds(h: &Harness) {
    let (reply, caller) = h.exchange().await;
    assert!(reply.unwrap() == REPLY);
    let expected = h.client.sign.as_ref().map(|_| &h.reader.identity().peer_id);
    assert!(caller.unwrap().as_ref() == expected);
}

/// Always try the application operation. A failure on the accepting side
/// alone isn't enough: not even the first request byte may be attempted.
async fn fails_closed(h: &Harness) -> (TransportError, TransportError) {
    let before = h.attempted.load(Ordering::Relaxed);
    let (Err(client), Err(server)) = h.exchange().await else {
        panic!("failed authentication exposed a session");
    };
    assert_eq!(h.attempted.load(Ordering::Relaxed), before);
    (client, server)
}

#[tokio::test(start_paused = true)]
async fn the_same_contact_can_authenticate_fresh_connections_with_or_without_a_caller() {
    for named in [true, false] {
        let h = Harness::new(named);
        succeeds(&h).await;
        succeeds(&h).await;
        assert!(h.attempted.load(Ordering::Relaxed) > 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_pinned_key_does_not_replace_chain_name_time_or_protocol_checks() {
    let mut other_root = Harness::new(true);
    other_root.client.tls = Harness::new(true).client.tls;
    assert_eq!(fails_closed(&other_root).await.0, Rejected);

    let wrong_name = CertificateParams::new(vec!["another.invalid".to_owned()]).unwrap();
    assert_eq!(
        fails_closed(&Harness::with_leaf(true, wrong_name)).await.0,
        Rejected
    );

    let mut future = CertificateParams::new(vec![tls::SERVICE.to_owned()]).unwrap();
    future.not_before = rcgen::date_time_ymd(2026, 1, 2);
    assert_eq!(
        fails_closed(&Harness::with_leaf(true, future)).await.0,
        Rejected
    );

    let mut no_protocol = Harness::new(true);
    Arc::make_mut(&mut no_protocol.client.tls)
        .alpn_protocols
        .clear();
    assert_eq!(fails_closed(&no_protocol).await.0, Rejected);
}

#[tokio::test(start_paused = true)]
async fn a_valid_certificate_cannot_replace_the_selected_adapter_key() {
    let h = Harness::new(true);
    let other = Harness::new(true);
    let (client, server) = duplex(1024);
    let (result, peer) = tokio::join!(
        tls::connect(&h.client.tls, client, &other.server.tls.endpoint),
        h.server.tls.accept(server)
    );
    assert!(matches!(result, Err(Rejected)));
    let (mut io, _) = peer.unwrap();
    expect_closed(&mut io).await;
}

type Change = fn(&mut SessionTarget, &mut ClientIdentity);

#[tokio::test(start_paused = true)]
async fn direct_binding_rejects_ineligible_local_selections_before_tls() {
    let h = Harness::new(true);
    let changes: &[(&str, Change)] = &[
        ("Tor", |t, _| t.server.scope = ContactScope::PublicTorOnly),
        ("private", |t, _| t.server.scope = ContactScope::Private(1)),
        ("helper", |t, _| t.server.role = ServingRole::BlindHelper),
        ("publisher", |_, c| c.role = ClientRole::Publisher),
        ("endpoint", |t, _| {
            t.endpoint.descriptor =
                EndpointDescriptor::from_static(TransportKind::DirectTcp, b"other");
        }),
        ("unbound adapter", |t, _| t.endpoint.adapter_id = None),
    ];
    for (case, change) in changes {
        let mut client = h.client.clone();
        let mut target = h.server.listener.target().clone();
        let expected = Arc::make_mut(&mut client.identities);
        change(&mut target, &mut expected.client);
        expected.server = target.server.clone();
        let (io, mut peer) = duplex(1024);
        let dial = client.connect(
            io,
            &target,
            &client.identities.client,
            h.route.validity(),
            CancellationToken::new(),
        );
        let (result, bytes) = tokio::join!(dial, async move { peer.read(&mut [0]).await.unwrap() });
        assert!(matches!(result, Err(Rejected)), "{case}");
        assert_eq!(bytes, 0, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_valid_service_cannot_substitute_a_peer_revision_body_or_reader() {
    let h = Harness::new(true);
    let changes: &[(&str, Change)] = &[
        ("peer", |t, _| {
            t.server.peer_id = PeerId::from_static(b"oak")
        }),
        ("revision", |t, _| t.revision.revision += 1),
        ("body", |t, _| t.revision.body_id = "different body".into()),
        ("reader", |_, c| {
            c.peer_id = PeerId::from_static(b"other reader")
        }),
    ];
    for (case, change) in changes {
        let mut client = h.client.clone();
        let expected = Arc::make_mut(&mut client.identities);
        let mut target = h.server.listener.target().clone();
        change(&mut target, &mut expected.client);
        expected.server = target.server.clone();
        client.sign = Some(Arc::new(|_| panic!("signed before checking the server")));
        let (io, peer) = duplex(1024);
        let dial = client.connect(
            io,
            &target,
            &client.identities.client,
            h.route.validity(),
            CancellationToken::new(),
        );
        let (result, server) = tokio::join!(dial, h.serve(peer));
        assert!(matches!(result, Err(Rejected)), "{case}");
        assert!(server.is_err(), "{case}");
    }
}

fn replay(sign: Sign) -> Sign {
    let first = OnceLock::new();
    Arc::new(move |message| *first.get_or_init(|| sign(message)))
}

#[tokio::test(start_paused = true)]
async fn neither_signature_survives_a_new_tls_connection() {
    let mut server = Harness::new(true);
    server.server.sign = replay(server.server.sign);
    succeeds(&server).await;
    assert_eq!(fails_closed(&server).await.0, Rejected);

    let mut caller = Harness::new(true);
    caller.client.sign = caller.client.sign.map(replay);
    succeeds(&caller).await;
    assert_eq!(fails_closed(&caller).await.1, Rejected);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_or_missing_named_proof_is_not_an_anonymous_read() {
    let mut h = Harness::new(true);
    h.client.sign = Some(h.server.sign.clone());
    assert_eq!(fails_closed(&h).await.1, Rejected);
    h.client.sign = None;
    assert_eq!(fails_closed(&h).await.0, Rejected);

    let mut h = Harness::new(true);
    h.server.sign = h.client.sign.clone().unwrap();
    assert_eq!(fails_closed(&h).await.0, Rejected);
}

#[tokio::test(start_paused = true)]
async fn a_caller_signature_for_the_server_direction_is_rejected() {
    let mut h = Harness::new(true);
    let saved = Arc::new(OnceLock::new());
    let server_message = saved.clone();
    let server = h.server.sign;
    h.server.sign = Arc::new(move |message| {
        server_message.get_or_init(|| message.to_vec());
        server(message)
    });
    let caller = h.client.sign.take().unwrap();
    h.client.sign = Some(Arc::new(move |_| caller(saved.get().unwrap())));
    assert_eq!(fails_closed(&h).await.1, Rejected);
}

async fn expect_closed(io: &mut tls::Stream) {
    match io.read(&mut [0]).await {
        Ok(0) => (),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => (),
        _ => panic!("expected closure without a confirmation or application byte"),
    }
}

async fn wait_for_caller(h: &Harness, io: tokio::io::DuplexStream) -> tls::Stream {
    let (mut stream, _) = tls::connect(&h.client.tls, io, &h.server.listener.target().endpoint)
        .await
        .unwrap();
    stream.read_exact(&mut [0; 64]).await.unwrap();
    stream
}

#[tokio::test(start_paused = true)]
async fn a_header_route_or_anonymous_marker_cannot_replace_or_expose_required_evidence() {
    let named = Harness::new(true);
    let anonymous = Harness::new(false);
    let mut header = [0; 65];
    let request = b"POST /v1/request HTTP/1.1\r\nX-Peer-ID: cedar\r\n\r\n";
    header[..request.len()].copy_from_slice(request);
    let mut bad_proof = [1; 65];
    let canary = "sensitive-proof-canary";
    bad_proof[1..=canary.len()].copy_from_slice(canary.as_bytes());
    for (h, frame) in [
        (&named, header),
        (&named, [0; 65]),
        (&named, bad_proof),
        (&anonymous, bad_proof),
    ] {
        let (client, server) = duplex(1024);
        let send = async {
            let mut io = wait_for_caller(h, client).await;
            io.write_all(&frame).await.unwrap();
            io.flush().await.unwrap();
            expect_closed(&mut io).await;
        };
        let ((), result) = tokio::join!(send, h.serve(server));
        let Err(error) = result else {
            panic!("unproved caller accepted");
        };
        assert_eq!(error, Rejected);
        assert!(!format!("{error:?}: {error}").contains(canary));
        assert_eq!(h.slots.available_permits(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_checked_certificate_must_still_be_current_at_the_first_write() {
    let mut leaf = CertificateParams::new(vec![tls::SERVICE.to_owned()]).unwrap();
    leaf.not_after = rcgen::date_time_ymd(2026, 1, 1) + Duration::from_secs(2);
    let h = Harness::with_leaf(true, leaf);
    let (client, server) = duplex(1024);
    let wait = async {
        let session = h.open(client).await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(h.read(&session).await, Err(Cancelled));
    };
    let ((), result) = tokio::join!(wait, h.serve(server));
    assert_eq!(result, Err(Cancelled));
    assert_eq!(h.attempted.load(Ordering::Relaxed), 0);
    assert_eq!(h.slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn caller_expiry_during_setup_precedes_the_longer_contact_and_open_deadlines() {
    let h = Harness::new(true);
    let expiry = h
        .client
        .identities
        .caller
        .as_ref()
        .unwrap()
        .permission
        .until;
    h.clock
        .sleep_until(expiry.saturating_sub(DurationNs::from_secs(1)))
        .await;
    let (client, server) = duplex(1024);
    let stalled = async {
        let mut io = wait_for_caller(&h, client).await;
        expect_closed(&mut io).await;
    };
    let ((), result) = tokio::join!(stalled, h.serve(server));
    assert_eq!(result, Err(Cancelled));
    assert_eq!(fails_closed(&h).await, (Cancelled, Cancelled));
}

#[tokio::test(start_paused = true)]
async fn withdrawal_interrupts_pending_proof_and_prevents_a_new_accept() {
    let h = Harness::new(true);
    let (client, server) = duplex(1024);
    let withdraw = async {
        let mut io = wait_for_caller(&h, client).await;
        h.server.listener.withdraw();
        expect_closed(&mut io).await;
    };
    let ((), result) = tokio::join!(withdraw, h.serve(server));
    assert_eq!(result, Err(Cancelled));
    assert_eq!(h.slots.available_permits(), 1);
    assert_eq!(fails_closed(&h).await.1, Cancelled);
}

#[tokio::test(start_paused = true)]
async fn revocation_after_authentication_prevents_the_first_application_byte() {
    let h = Harness::new(true);
    let (client, server) = duplex(1024);
    let revoke = async {
        let session = h.open(client).await.unwrap();
        h.client.identities.serving.permission.revoked.cancel();
        assert_eq!(h.read(&session).await, Err(Cancelled));
    };
    let ((), result) = tokio::join!(revoke, h.serve(server));
    assert_eq!(result, Err(Cancelled));
    assert_eq!(h.attempted.load(Ordering::Relaxed), 0);
    assert_eq!(h.slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_absolute_open_deadline_covers_stalled_tls_and_partial_proofs() {
    let h = Harness::new(true);
    let (io, mut peer) = duplex(8);
    assert!(matches!(h.open(io).await, Err(TimedOut)));
    assert_eq!(peer.read_to_end(&mut Vec::new()).await.unwrap(), 8);

    let start = h.clock.now();
    let (client, server) = duplex(1024);
    let stall = async {
        let mut io = wait_for_caller(&h, client).await;
        tokio::time::advance(OPEN.to_std() / 2).await;
        io.write_all(&[1]).await.unwrap();
        io.flush().await.unwrap();
        expect_closed(&mut io).await;
    };
    let ((), result) = tokio::join!(stall, h.serve(server));
    assert_eq!(result, Err(TimedOut));
    let elapsed = h.clock.now().saturating_duration_since(start).to_std();
    assert!(elapsed >= OPEN.to_std() && elapsed <= OPEN.to_std() + Duration::from_millis(1));
    assert_eq!(h.slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_dial_or_dropping_an_accept_closes_the_stream_and_releases_the_slot() {
    let h = Harness::new(true);
    let (client, server) = duplex(1024);
    let cancel = async {
        let (mut io, _) = h.server.tls.accept(server).await.unwrap();
        h.stop.cancel();
        expect_closed(&mut io).await;
    };
    let ((), result) = tokio::join!(cancel, h.open(client));
    assert!(matches!(result, Err(Cancelled)));

    let h = Harness::new(false);
    let (mut peer, io) = duplex(1024);
    let mut accept = Box::pin(h.serve(io));
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(h.slots.available_permits(), 0);
    drop(accept);
    assert_eq!(h.slots.available_permits(), 1);
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
}
