use std::collections::BTreeSet;

use collective_host::{
    GetObjectRequest, OP_GET_OBJECT, PEER_WIRE_VERSION_DRAFT_V1, PeerClientError,
};
use collective_object::{CompressionCodec, WriteEncryption, encode_object};
use collective_sim::{HostConfig, SimFaultAction, Simulator};
use collective_storage::LocalStore;
use collective_transport::{CallOptions, OperationId, TransportError, TransportKind};

use super::*;
use crate::filesystem::{DRAFT, ReadLog, host};

type Page = (Cid, Arc<[u8]>);

fn page(byte: u8, len: usize) -> Page {
    let object = encode_object(
        &[],
        &vec![byte; len],
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        DRAFT,
    )
    .unwrap();
    let raw = object.raw_bytes();
    (Cid::from_draft_sha512(raw), Arc::from(raw))
}

struct Probe {
    result: Result<(), FsError<ReadError>>,
    held: BTreeSet<Cid>,
    calls: Vec<FaultCallContext>,
    trial: Trial,
}

/// Offer the same bare frontier to the real host and simulated publisher
/// without needing a particular filesystem writer to hit a wire boundary.
fn fetch(objects: &[Page], fault: Option<(OperationId, SimFaultAction)>) -> Probe {
    let mut sim = Simulator::with_seed(1000);
    let source = sim.add_host(HostConfig::new(64 << 20)).unwrap();
    let publisher = host(&source, RETRIES, CACHE).unwrap();
    assert!(source.register_handler(Arc::new(wire::Publisher {
        host: publisher.peer_handler(),
        fault: None,
    })));
    let ctx = sim.add_host(HostConfig::new(64 << 20)).unwrap();
    let trial = Trial::new(Schedule::Batch);
    let reader = trial.host(&ctx).unwrap();
    reader.set_known_peers([source.peer_id().clone()]);
    let log = Arc::new(ReadLog::new(source.host_id()));
    sim.add_fault_hook(log.clone());
    if let Some((op, action)) = fault {
        sim.set_persistent_fault(None, None, Some(op), action);
    }
    let objects = objects.to_vec();
    let (result, trial) = sim
        .block_on(async move {
            let mut ids = Vec::new();
            for (cid, bytes) in &objects {
                source.store().put_object(cid, bytes.clone()).await.unwrap();
                ids.push(cid.clone());
            }
            source.store().flush().await.unwrap();
            let mut pages = Pages {
                reader: &reader,
                trial: &trial,
                cancel: &CancellationToken::new(),
                staged: BTreeMap::new(),
            };
            let result = async {
                for (i, (cid, expected)) in objects.iter().enumerate() {
                    // The frontier can repeat the currently demanded CID.
                    let actual = pages.fetch_page(cid, &ids[i..]).await?;
                    assert!(actual == *expected);
                }
                Ok(())
            }
            .await;
            reader.shutdown();
            (result, trial)
        })
        .unwrap();
    publisher.shutdown();
    Probe {
        result,
        held: ctx.store().durable_object_cids(),
        calls: log.take_calls(&ctx, TransportKind::Sim).unwrap(),
        trial,
    }
}

#[test]
fn batch_rejects_other_readers_sources_and_unoffered_cids() {
    let mut sim = Simulator::with_seed(1000);
    let mut ctx = || sim.add_host(HostConfig::new(64 << 20)).unwrap();
    let trial = Trial::new(Schedule::Batch);
    let reader = trial.host(&ctx()).unwrap();
    let source = ctx();
    let other = ctx();
    reader.set_known_peers([source.peer_id().clone()]);
    let [a, b, unrelated] = [1, 2, 3].map(|n| Cid::from_draft_sha256(&[n]));
    let collector = trial.collector.as_ref().unwrap();
    collector.open(&reader, &[&a, &b]);
    let opts = CallOptions::default().with_idempotent(true);
    for (from, to, cid) in [
        (other.peer_id(), source.peer_id(), a.clone()),
        (reader.peer_id(), other.peer_id(), b.clone()),
        (reader.peer_id(), source.peer_id(), unrelated),
    ] {
        let payload = GetObjectRequest::new(cid).encode();
        assert!(matches!(
            collector.collect(from, to, &payload, &opts),
            Err(TransportError::Rejected)
        ));
    }
    assert!(collector.close().unwrap().is_empty());
    reader.shutdown();
}

#[test]
fn batch_splits_by_encoded_bytes_and_only_retries_the_deferred_object_once() {
    // Four SHA-512 CIDs exceed the request cap. Two large pages together
    // exceed the response cap, but the third small page still fits.
    let objects = [
        page(1, RAW_LIMIT / 2),
        page(2, RAW_LIMIT / 2),
        page(3, 8),
        page(4, 8),
    ];
    let ids = objects.each_ref().map(|(cid, _)| cid.clone());
    for fail in [false, true] {
        let fault = fail.then_some((
            OP_GET_OBJECT,
            SimFaultAction::Fail(TransportError::Overloaded),
        ));
        let probe = fetch(&objects, fault);
        let (_, metrics) = probe.trial.finish(&probe.calls).unwrap();
        let calls = metrics.calls;
        assert_eq!(calls[0].cids, ids[..3]);
        let receipt = calls[0].receipt.as_ref().unwrap();
        assert_eq!(receipt.items[1], (ids[1].clone(), wire::Item::Deferred));
        assert!(receipt.encoded_bytes <= wire::RESPONSE_LIMIT);
        assert_eq!(calls[1].cids, ids[1..2]);
        assert_eq!(calls[1].attempt, 2);
        if fail {
            assert!(probe.result.is_err());
            assert_eq!(calls.len(), 2);
            assert!(!probe.held.contains(&ids[1]));
        } else {
            probe.result.unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[2].cids, ids[3..]);
            assert_eq!(metrics.waves, 3);
            assert_eq!(probe.held, BTreeSet::from(ids.clone()));
        }
    }
}

#[test]
fn batch_correlates_reordered_items_and_rejects_bad_frames_before_caching() {
    let objects = [page(1, 9), page(2, 10)];
    let [a, b] = &objects;
    let other = page(3, 11);
    let reply = |items: &[&Page]| {
        let mut bytes = vec![PEER_WIRE_VERSION_DRAFT_V1, items.len() as u8];
        for (cid, raw) in items {
            bytes.extend_from_slice(cid.as_canonical_bytes());
            bytes.push(1);
            bytes.extend_from_slice(&(raw.len() as u32).to_be_bytes());
            bytes.extend_from_slice(raw);
        }
        bytes
    };
    let deliver = |bytes: Vec<u8>| SimFaultAction::ReturnBytes(bytes.into());
    let reversed = fetch(&objects, Some((wire::GET_MANY, deliver(reply(&[b, a])))));
    reversed.result.unwrap();
    assert_eq!(reversed.held.len(), 2);
    let (_, metrics) = reversed.trial.finish(&reversed.calls).unwrap();
    assert_eq!(metrics.calls.len(), 1);
    assert_eq!(metrics.calls[0].receipt.as_ref().unwrap().items[0].0, b.0);

    let mut truncated = reply(&[a, b]);
    truncated.pop();
    let mut oversized = reply(&[a, b]);
    let length = 2 + a.0.as_canonical_bytes().len() + 1;
    oversized[length..length + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    let mut trailing = reply(&[a, b]);
    trailing.push(0);
    for fault in [
        deliver(reply(&[a])),
        deliver(reply(&[a, a])),
        deliver(reply(&[a, &other])),
        deliver(truncated),
        deliver(oversized),
        deliver(trailing),
        SimFaultAction::oversized(1),
    ] {
        let bad = fetch(&objects, Some((wire::GET_MANY, fault)));
        assert!(matches!(
            bad.result,
            Err(FsError::Fetch {
                source: ReadError::FetchFailed {
                    last_error: PeerClientError::Transport(TransportError::MalformedResponse),
                    ..
                },
                ..
            })
        ));
        assert!(bad.held.is_empty());
        assert_eq!(bad.calls.len(), 1);
    }
}
