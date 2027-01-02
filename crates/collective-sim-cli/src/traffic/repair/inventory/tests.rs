use super::*;
use collective_host::{
    HasObjectResponse, Host, HostCapabilities, HostConfig, ListRootsResponse, OP_GET_OBJECT,
    OP_HAS_OBJECT, OP_LIST_ROOTS, PeerClient, ReplicationConfig,
};
use collective_object::Cid;
use collective_runtime::{CancellationToken, DurationNs};
use collective_sim::{HostConfig as SimHost, Simulator};
use collective_transport::{
    Bytes, FaultAction, LoopbackPeerTransport, PeerContext, PeerId, TransportError, TransportKind,
};
use std::sync::Arc;

fn inputs() -> Result<(LoadedScenario, LoadedLinkProfile), Error> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
    Ok((
        LoadedScenario::from_path(&root.join(format!("smoke/{SCENARIO}.json")))?,
        LoadedLinkProfile::from_path(&root.join("profiles/direct.json"))?,
    ))
}

#[test]
fn loss_on_a_partial_tree_needs_descendant_probes_and_a_verified_repair() -> Result<(), Error> {
    let (source, link) = inputs()?;
    let tiny = observe(&source, &link, SEEDS[0], 1, "high-churn", false)?;
    let exact = observe(&source, &link, SEEDS[0], 1, "high-churn", true)?;
    assert!(tiny.eligible && exact.eligible);
    assert_eq!(tiny.wire(), exact.wire());
    assert_eq!(tiny.detection, exact.detection);
    assert_eq!(tiny.detection.len(), 14);
    assert!(tiny.detection.values().all(Option::is_some));
    let phase = tiny.phases[1].json();
    let operations = phase.as_object().unwrap()["operations"]
        .as_object()
        .unwrap();
    assert!(
        operations["descendants"].as_object().unwrap()["round_trips"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(tiny.outcomes["recovery_ns"].is_some());
    assert_eq!(tiny.outcomes["unrestored"], Some(0));
    assert!(crate::cli::parse_cli_args(["inventory-experiment", "--seeds", "90000"]).is_err());
    Ok(())
}

#[test]
fn stable_multiroot_control_separates_discovery_and_repeated_fields() -> Result<(), Error> {
    let (source, link) = inputs()?;
    let row = observe(&source, &link, SEEDS[0], MATCHED, "identical", false)?;
    let (total, ceiling, supported) = row.phases[1].screen();
    assert!(row.eligible && 0 < supported && supported < ceiling && ceiling < total);
    let steady = row.phases[1].json();
    let summary = steady.as_object().unwrap();
    assert_eq!(summary["repeated_root_bytes"], Json::uint128(supported));
    assert_eq!(summary["repeated_descendant_bytes"], Json::uint128(0));
    assert!(summary["partial"].as_u64().unwrap() > 0);
    assert!(summary["complete"].as_u64().unwrap() > 0);
    let exact = observe(&source, &link, SEEDS[0], MATCHED, "identical", true)?;
    let batched = exact.phases[1].json();
    let batched = batched.as_object().unwrap();
    assert!(exact.eligible && batched["page_answers_used"].as_u64().unwrap() > 0);
    assert_eq!(row.phases[0].json(), exact.phases[0].json());
    for field in ["absent", "partial", "complete"] {
        assert_eq!(summary[field], batched[field]);
    }
    assert!(
        exact.phases[1].split.control_total_bytes() < row.phases[1].split.control_total_bytes()
    );
    assert_eq!(
        screen(MATCHED, "identical", "direct", &[row])?.0,
        "inconclusive"
    );
    Ok(())
}

#[test]
fn lost_pages_expiry_and_empty_listings_fall_back_without_reusing_absence() -> Result<(), Error> {
    let (source, _) = inputs()?;
    let mut catalog = Fixture::new(&source, "direct", SEEDS[0], MATCHED, "identical")?.catalog;
    catalog.exact = true;
    let mut sim = Simulator::with_seed(SEEDS[0]);
    let caller = sim.add_host(SimHost::new(1024))?;
    let remote = sim.add_host(SimHost::new(1024))?;
    let peer = remote.peer_id().clone();
    let host = Host::new(
        HostConfig::new(peer.clone()).with_replication(ReplicationConfig::new()),
        HostCapabilities::new(
            remote.clock_arc(),
            remote.rng_source_arc(),
            remote.tasks().child_group(),
            remote.transport_arc(),
            remote.store_arc(),
        ),
    );
    let roots = [
        Cid::from_draft_sha256(b"one"),
        Cid::from_draft_sha256(b"two"),
    ];
    for root in &roots {
        assert!(host.track_root(root.clone()));
    }
    let handler = catalog.server(vec![caller.peer_id().clone()], host.peer_handler());
    let clock = caller.clock_arc();
    let wire = Arc::new(
        LoopbackPeerTransport::new(clock.clone()).with_local_peer(caller.peer_id().clone()),
    );
    wire.register_peer(peer.clone(), handler.clone());
    let client =
        PeerClient::new(catalog.client(&caller, std::slice::from_ref(&peer), wire.clone(), None));
    sim.block_on(async move {
        let outside = PeerContext::new(TransportKind::Sim, CancellationToken::new())
            .with_source(Some(PeerId::from_u64(99)));
        let mut request = vec![1; 19];
        request[1..3].copy_from_slice(&3u16.to_be_bytes());
        assert_eq!(
            handler
                .handle_request(&outside, batch::CHECK, request.into())
                .await,
            Err(TransportError::Rejected)
        );

        let positive = || {
            wire.inject_next_fault(
                None,
                Some(OP_HAS_OBJECT),
                FaultAction::ReturnBytes(HasObjectResponse::present_complete().encode()),
            )
        };
        let calls = || {
            wire.recorded_calls()
                .into_iter()
                .map(|c| c.op)
                .collect::<Vec<_>>()
        };
        // A listed root need not actually be held.
        assert_eq!(client.list_roots(&peer).await?.len(), 2);
        for root in &roots {
            assert!(!client.has_object(&peer, root).await?.is_present());
        }
        for fault in [
            FaultAction::Fail(TransportError::TimedOut),
            FaultAction::ReturnBytes(Bytes::from(vec![0; 35])),
            FaultAction::ReturnBytes(Bytes::from(vec![0; 36])),
            FaultAction::ReturnBytes(Bytes::from(vec![0; 65])),
        ] {
            client.list_roots(&peer).await?;
            wire.clear_recorded_calls();
            wire.inject_next_fault(None, Some(batch::CHECK), fault);
            positive();
            assert!(
                client
                    .has_object(&peer, &roots[0])
                    .await?
                    .is_complete_copy()
            );
            assert!(!client.has_object(&peer, &roots[1]).await?.is_present());
            assert_eq!(calls(), [batch::CHECK, OP_HAS_OBJECT, OP_HAS_OBJECT]);
        }

        client.list_roots(&peer).await?;
        wire.clear_recorded_calls();
        assert!(!client.has_object(&peer, &roots[0]).await?.is_present());
        clock.sleep(DurationNs::from_secs(5)).await;
        positive();
        assert!(
            client
                .has_object(&peer, &roots[1])
                .await?
                .is_complete_copy()
        );
        assert_eq!(calls(), [batch::CHECK, OP_HAS_OBJECT]);

        // Same page size, different names between listing and batch.
        client.list_roots(&peer).await?;
        assert!(host.untrack_root(&roots[1]));
        assert!(host.track_root(Cid::from_draft_sha256(b"three")));
        wire.clear_recorded_calls();
        positive();
        assert!(
            client
                .has_object(&peer, &roots[1])
                .await?
                .is_complete_copy()
        );
        assert_eq!(calls(), [batch::CHECK, OP_HAS_OBJECT]);

        wire.inject_next_fault(
            None,
            Some(OP_LIST_ROOTS),
            FaultAction::ReturnBytes(ListRootsResponse::empty().encode()),
        );
        assert!(client.list_roots(&peer).await?.is_empty());
        wire.clear_recorded_calls();
        positive();
        assert!(
            client
                .has_object(&peer, &roots[0])
                .await?
                .is_complete_copy()
        );
        assert_eq!(calls(), [OP_HAS_OBJECT]);
        wire.inject_next_fault(
            None,
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(Bytes::from_static(b"not the requested object")),
        );
        assert!(
            client
                .get_object(&peer, &roots[0])
                .await
                .unwrap_err()
                .is_integrity_mismatch()
        );
        Ok::<_, Error>(())
    })??;
    Ok(())
}
