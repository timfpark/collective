use std::sync::Arc;

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::reader::{ReadError as PathError, Reader};
use collective_host::{Host, HostCapabilities, HostConfig, PeerClientError, ReadError};
use collective_object::ObjectRef;
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig as SimHostConfig, HostContext, NetworkFaultHook,
    NetworkProfile, SimFaultAction, Simulator,
};
use collective_transport::{CallKind, TransportKind};

use crate::{
    ABSENT, DIRECTORY, DRAFT, Failure, Fixture, Observation, PAGE, Requests, SESSIONS, SIBLING,
    Step, Traffic,
};

impl NetworkFaultHook for Requests {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        assert_eq!(call.kind, CallKind::Request);
        assert_eq!(call.transport, TransportKind::Sim);
        let (_, corrupt) = self.record(&call.op, &call.payload);
        if corrupt {
            FaultDecision::Inject(SimFaultAction::bit_flip(0, 1))
        } else {
            FaultDecision::PassThrough
        }
    }
}

pub(super) fn host(ctx: &HostContext) -> Host {
    let capabilities = HostCapabilities::new(
        ctx.clock_arc(),
        ctx.rng_source_arc(),
        ctx.tasks().child_group(),
        ctx.transport_arc(),
        ctx.store_arc(),
    );
    let config = HostConfig::new(ctx.peer_id().clone()).with_max_retries_per_peer(0);
    let host = Host::new(config, capabilities);
    host.start().unwrap();
    host
}

async fn read(
    host: Arc<Host>,
    root: ObjectRef,
    step: Step,
) -> Result<Vec<u8>, PathError<ReadError>> {
    let mut reader = Reader::new(root, DRAFT, async move |cid| {
        host.fetch_object_bytes(cid).await.map(|o| o.raw_bytes)
    })
    .unwrap();
    match step {
        Step::Join => {
            reader.list("").await?;
            Ok(Vec::new())
        }
        Step::List => {
            let listing = reader.list(DIRECTORY).await?;
            let mut names = Vec::new();
            for entry in listing.entries() {
                assert_eq!(entry.kind, EntryKind::File);
                names.extend_from_slice(entry.name.as_bytes());
                names.push(b'\n');
            }
            Ok(names)
        }
        Step::OfflineAbsent => reader.read_file(ABSENT).await,
        Step::OfflineMiss => reader.read_file(SIBLING).await,
        _ => reader.read_file(PAGE).await,
    }
}

fn observe(
    step: Step,
    sim: &mut Simulator,
    ctx: &HostContext,
    reader: Arc<Host>,
    calls: &Requests,
    fixture: &Fixture,
) -> Observation {
    let before = ctx.transport().telemetry();
    let result = sim
        .block_on(read(reader, fixture.snapshot.root().clone(), step))
        .unwrap();
    let after = ctx.transport().telemetry();
    let cids = calls.take();
    let path = &fixture.path;
    let (requested, cached) = match step {
        Step::Join => (&path[..1], 1),
        Step::List => (&path[1..2], 2),
        Step::BadReply => (&path[2..], 3),
        Step::Retry => (&path[3..], 4),
        Step::FirstOpen => (&path[2..], 4),
        Step::Repeat | Step::OfflineHit | Step::OfflineAbsent | Step::OfflineMiss => (&[][..], 4),
    };
    assert_eq!(cids, requested, "{step:?}: simulated GetObject");
    assert_eq!(
        ctx.store().live_object_cids(),
        path[..cached].iter().cloned().collect(),
        "{step:?}: simulated cache"
    );
    if matches!(step, Step::Repeat | Step::OfflineHit | Step::OfflineAbsent) {
        assert_eq!(before, after, "{step:?}: cached read used the network");
    }
    let exchanges = Traffic::Exchanges {
        requested: cids,
        request_bytes: after.tx_bytes - before.tx_bytes,
        reply_bytes: after.rx_bytes - before.rx_bytes,
    };
    let (result, traffic) = match step {
        Step::BadReply => {
            let Err(PathError::Fetch {
                cid,
                source:
                    ReadError::FetchFailed {
                        last_error: PeerClientError::IntegrityMismatch { expected, actual },
                        telemetry,
                        ..
                    },
            }) = result
            else {
                panic!("expected a peer integrity failure, got {:?}", result.err());
            };
            assert_eq!(cid, path[3]);
            assert_eq!(expected, cid);
            assert_ne!(actual, cid);
            assert_eq!(telemetry.corrupt_rejections, 1);
            assert_eq!(telemetry.remote_fetches, 0);
            (Err(Failure::Integrity), exchanges)
        }
        Step::OfflineAbsent => {
            assert!(matches!(result, Err(PathError::NameAbsent { .. })));
            (Err(Failure::NameAbsent), exchanges)
        }
        Step::OfflineMiss => {
            let Err(PathError::Fetch {
                cid,
                source: ReadError::UnavailableLocally { .. },
            }) = result
            else {
                panic!("expected unavailable page 8, got {:?}", result.err());
            };
            assert_eq!(cid, fixture.sibling);
            assert_eq!(after.errors_unreachable - before.errors_unreachable, 1);
            assert_eq!(after.total_wire_bytes(), before.total_wire_bytes());
            (Err(Failure::Unreachable), Traffic::Unreachable(cid))
        }
        _ => {
            let bytes = result.unwrap_or_else(|error| panic!("{step:?}: {error}"));
            let expected: &[u8] = match step {
                Step::Join => b"",
                Step::List => b"page-07.txt\npage-08.txt\n",
                _ => &fixture.files[0].1,
            };
            assert!(
                bytes == expected,
                "{step:?}: simulation returned wrong bytes"
            );
            (Ok(bytes), exchanges)
        }
    };
    Observation {
        result,
        traffic,
        cache_bytes: ctx.store().usage_snapshot().live_bytes(),
    }
}

pub fn run(fixture: &Fixture) -> Vec<(Step, Observation)> {
    let mut sim = Simulator::with_seed(1000);
    let config = SimHostConfig::new(1 << 20).with_network_profile(NetworkProfile::home_broadband());
    let source = sim.add_host(config.clone()).unwrap();
    let publisher = host(&source);
    assert!(source.register_handler(publisher.peer_handler()));
    let (root, objects) = fixture.snapshot.clone().into_parts();
    let publisher = sim
        .block_on(async move {
            publisher
                .write_objects(objects, std::slice::from_ref(root.cid()))
                .await
                .unwrap();
            publisher
        })
        .unwrap();
    let calls = Arc::new(Requests::default());
    sim.add_fault_hook(calls.clone());
    let mut run = Vec::new();
    for session in SESSIONS {
        let ctx = sim.add_host(config.clone()).unwrap();
        let reader = Arc::new(host(&ctx));
        reader.set_known_peers([source.peer_id().clone()]);
        for &step in session {
            if step == Step::BadReply {
                calls.corrupt_next(&fixture.path[3]);
            }
            if step == Step::OfflineHit {
                publisher.shutdown();
                sim.depart_host(source.host_id()).unwrap();
            }
            let sample = observe(step, &mut sim, &ctx, reader.clone(), &calls, fixture);
            run.push((step, sample));
        }
        reader.shutdown();
        sim.depart_host(ctx.host_id()).unwrap();
    }
    run
}
