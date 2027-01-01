//! Same trial API and wire requests, with a simulated route or the separately
//! confirmed loopback publisher. Neither adapter provides a second cache.

use std::net::SocketAddr;
use std::sync::Arc;

use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::{
    Catalog, Limits, Output, PeerError, Policy, Request, Source, Status,
};
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_http::{HttpPeerTransport, LoopbackTcpDialer};
use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock, DurationNs};
use collective_sim::{HostConfig, NetworkProfile, Simulator};
use collective_tokio::TokioClock;
use collective_transport::{
    CallOptions, EndpointDescriptor, EndpointTransport, PeerId, PeerTransport, TransportKind,
};

use super::{Fixture, PAGE, Requests, simulated};

struct Publisher {
    address: SocketAddr,
    clock: Arc<dyn Clock>,
    simulated: Option<(Arc<dyn PeerTransport>, PeerId)>,
}

impl Source for Publisher {
    fn policy(&self) -> Policy {
        Policy::DirectLoopback
    }

    fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    fn fetch<'a>(
        &'a self,
        peer: SocketAddr,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<Arc<[u8]>, PeerError>> {
        Box::pin(async move {
            assert_eq!(peer, self.address);
            let payload = GetObjectRequest::new(cid.clone()).encode();
            let options = CallOptions::default().with_timeout(DurationNs::from_secs(1));
            let bytes = match &self.simulated {
                Some((network, id)) => network.request(id, OP_GET_OBJECT, payload, options).await,
                None => {
                    HttpPeerTransport::new(LoopbackTcpDialer, self.clock.clone(), 1, 1)
                        .request_endpoint(
                            &PeerId::from_static(b"town"),
                            &EndpointDescriptor::new(TransportKind::DirectTcp, peer.to_string()),
                            OP_GET_OBJECT,
                            payload,
                            options,
                        )
                        .await
                }
            }
            .expect("one successful GetObject");
            Ok(Arc::from(bytes.as_ref()))
        })
    }
}

async fn visit(source: Publisher, root: Cid, page: Vec<u8>) -> Status {
    let catalog = Catalog::new(Limits::default()).unwrap();
    let link = PublicLink::new(root.clone(), "town", source.address).unwrap();
    let proposal = catalog.prepare(&source, &link, None).await.unwrap();
    assert_eq!(proposal.receipt().root, root);
    assert_eq!(proposal.receipt().alias, "town");
    let joined = proposal.commit().unwrap();
    assert_eq!(catalog.status().peer_requests, 1);
    for _ in 0..2 {
        let read = catalog
            .select(&source, "town", Request::Open(PAGE))
            .unwrap();
        let checked = read.run().await.unwrap();
        assert_eq!(checked.generation, joined.generation);
        assert_eq!(checked.root, root);
        assert!(matches!(checked.output, Output::File(bytes) if bytes == page));
        assert_eq!(catalog.status().peer_requests, 4);
    }
    let warm = catalog.status();
    assert_eq!(warm.received_bytes, warm.cache.raw_bytes as u64);
    assert_eq!((warm.reads, warm.in_flight, warm.work_bytes), (0, 0, 0));
    catalog.leave("town").await.unwrap();
    assert_eq!(catalog.status().cache.objects, 0);
    warm
}

pub(super) async fn check(fixture: &Fixture, address: SocketAddr) {
    let mut sim = Simulator::with_seed(1000);
    let config = HostConfig::new(1 << 20).with_network_profile(NetworkProfile::home_broadband());
    let publisher = sim.add_host(config.clone()).unwrap();
    let reader = sim.add_host(config).unwrap();
    let host = simulated::host(&publisher);
    assert!(publisher.register_handler(host.peer_handler()));
    let calls = Arc::new(Requests::default());
    sim.add_fault_hook(calls.clone());
    let simulated = Publisher {
        address: "127.0.0.1:1".parse().unwrap(),
        clock: reader.clock_arc(),
        simulated: Some((reader.transport_arc(), publisher.peer_id().clone())),
    };
    let (root, objects) = fixture.snapshot.clone().into_parts();
    let page = fixture.files[0].1.clone();
    let expected = sim
        .block_on(async move {
            host.write_objects(objects, std::slice::from_ref(root.cid()))
                .await
                .unwrap();
            let observed = visit(simulated, root.cid().clone(), page).await;
            host.shutdown();
            observed
        })
        .unwrap();
    assert_eq!(calls.take(), fixture.path);
    let direct = Publisher {
        address,
        clock: Arc::new(TokioClock::new()),
        simulated: None,
    };
    let actual = visit(direct, fixture.path[0].clone(), fixture.files[0].1.clone()).await;
    assert_eq!(actual, expected);
}
