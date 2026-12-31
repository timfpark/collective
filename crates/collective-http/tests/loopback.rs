use std::net::Ipv4Addr;
use std::time::Duration;

use collective_http::{LoopbackTcpDialer, LoopbackTcpListener};
use collective_runtime::CancellationToken;
use collective_transport::{
    EndpointDescriptor, StreamDialer, StreamListener, TransportError, TransportKind,
};
use futures_util::{AsyncReadExt, FutureExt};

#[test]
fn invalid_addresses_and_other_transports_are_rejected_before_socket_io() {
    // Deliberately no Tokio I/O runtime: rejection must be immediate.
    for ip in [
        "0.0.0.0",
        "::",
        "127.0.0.2",
        "192.0.2.1",
        "2001:db8::1",
        "::ffff:127.0.0.1",
    ] {
        let result = LoopbackTcpListener::bind(ip.parse().unwrap()).now_or_never();
        assert!(matches!(result, Some(Err(TransportError::Rejected))));
    }
    let reject = |endpoint: EndpointDescriptor| {
        let result = LoopbackTcpDialer
            .dial(&endpoint, CancellationToken::new())
            .now_or_never();
        assert!(matches!(result, Some(Err(TransportError::Rejected))));
    };
    for bytes in [
        b"".as_slice(),
        b"\xff",
        b"0.0.0.0:1",
        b"[::]:1",
        b"127.0.0.2:1",
        b"192.0.2.1:1",
        b"[2001:db8::1]:1",
        b"[::ffff:127.0.0.1]:1",
        b"[::1%1]:1",
        b"localhost:1",
        b"127.0.0.1",
        b"127.0.0.1:0",
        b"[::1]:65536",
        b"127.0.0.1:01",
        b"127.0.0.1:1,192.0.2.1:2",
        b"[::1]:1?net=tor",
    ] {
        reject(EndpointDescriptor::from_static(
            TransportKind::DirectTcp,
            bytes,
        ));
    }
    for kind in [
        TransportKind::Tor,
        TransportKind::Sim,
        TransportKind::Custom(1),
    ] {
        reject(EndpointDescriptor::from_static(kind, b"127.0.0.1:1"));
    }
}

#[test]
fn cancelled_dials_never_connect_on_either_loopback_family() {
    for address in ["127.0.0.1:65535", "[::1]:1"] {
        let endpoint = EndpointDescriptor::new(TransportKind::DirectTcp, address);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let result = LoopbackTcpDialer.dial(&endpoint, cancel).now_or_never();
        assert!(matches!(result, Some(Err(TransportError::Cancelled))));
    }
}

#[tokio::test]
async fn cancelled_accept_leaves_the_bound_listener_ready_for_an_unauthenticated_stream() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
            .await
            .unwrap();
        assert_eq!(listener.local_addr().ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(listener.local_addr().port(), 0);
        let cancel = CancellationToken::new();
        let mut accept = listener.accept(cancel.clone());
        assert!(accept.as_mut().now_or_never().is_none());
        cancel.cancel();
        assert_eq!(accept.await.unwrap_err(), TransportError::Cancelled);

        let endpoint = listener.local_endpoints().pop().unwrap();
        let (dialed, accepted) = tokio::join!(
            LoopbackTcpDialer.dial(&endpoint, CancellationToken::new()),
            listener.accept(CancellationToken::new()),
        );
        let accepted = accepted.unwrap().unwrap();
        assert_eq!(accepted.transport(), TransportKind::DirectTcp);
        assert_eq!(accepted.peer_id(), None);
        drop(dialed.unwrap());
        assert_eq!(accepted.into_stream().read(&mut [0]).await.unwrap(), 0);
    })
    .await
    .expect("loopback connection stalled");
}
