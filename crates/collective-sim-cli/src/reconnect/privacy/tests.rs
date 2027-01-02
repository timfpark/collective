use std::path::Path;

use collective_host::encode_shard_object_stream_frame;
use collective_object::{
    CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
};
use collective_sim::{CircuitAction, ScopedEventKind as Event, ScopedFrameKind as Frame};
use collective_transport::{Bytes, TransportKind};

use super::*;
use crate::config::LoadedLinkProfile;
use crate::reconnect::{Arm, run};

fn dual() -> Network {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");
    let profile = LoadedLinkProfile::from_path(&path).unwrap();
    Network::new(&profile, "dual").unwrap()
}

fn fixture() -> (Rules, Evidence) {
    let (rules, evidence, _) = roles::exercise(&dual(), 1000).unwrap();
    let coverage = evidence.inspect(&rules).expect("clean verified reads");
    assert!(coverage.requests > coverage.established && coverage.circuit_reuses > 0);
    (rules, evidence)
}

fn fails(rules: &Rules, evidence: &Evidence, expected: &str) -> String {
    let check = || {
        evidence
            .inspect(rules)
            .err()
            .expect("audit passed")
            .to_string()
    };
    let reason = check();
    assert_eq!(reason, check());
    assert!(reason.starts_with(expected), "{reason}");
    reason
}

#[test]
fn hygiene_requires_both_the_verified_reads_and_the_dropped_attempt() {
    let network = dual();
    let plan = Plan::new(network.scope, Case::Move);
    let mut moved = run(&network, &plan, 1000, Arm::Scoped, true)
        .unwrap()
        .privacy
        .unwrap();
    let (mut rules, evidence, _) = roles::exercise(&network, 1000).unwrap();
    let mut roles = evidence.inspect(&rules).unwrap();
    hygiene::fixture(&rules, &roles, &moved).unwrap();
    let gap = |rules: &Rules, roles: &Coverage, moved: &Coverage| {
        let check = || {
            hygiene::fixture(rules, roles, moved)
                .unwrap_err()
                .to_string()
        };
        let reason = check();
        assert!(reason.starts_with(COVERAGE), "{reason}");
        assert_eq!(reason, check());
    };
    let dropped = std::mem::take(&mut moved.dropped_requests);
    gap(&rules, &roles, &moved);
    moved.dropped_requests = dropped;
    let streams = std::mem::take(&mut roles.reused_streams);
    gap(&rules, &roles, &moved);
    roles.reused_streams = streams;
    let checks = std::mem::take(&mut roles.checks);
    gap(&rules, &roles, &moved);
    roles.checks = checks;
    rules.keys.pop().unwrap();
    gap(&rules, &evidence.inspect(&rules).unwrap(), &moved);
    rules.keys.clear();
    fails(&rules, &evidence, COVERAGE);
}

#[test]
fn same_window_reuses_the_channel_but_switch_reset_expiry_and_publications_cannot() {
    let (rules, mut e) = fixture();
    let mut readers = Vec::new();
    let mut publishers = Vec::new();
    let publisher = rules
        .windows
        .iter()
        .find(|w| matches!(w.activity, Activity::Publish(_)))
        .unwrap()
        .from;
    for (i, w) in rules.windows.iter().enumerate() {
        match w.activity {
            Activity::Read(_) if w.from == publisher => readers.push(i),
            Activity::Publish(_) => publishers.push(i),
            _ => {}
        }
    }
    assert_eq!(readers.len(), 5);
    assert_eq!(publishers.len(), 3);
    for (prior, next) in readers
        .windows(2)
        .chain(publishers.windows(2))
        .map(|p| (p[0], p[1]))
        .chain([(readers[0], publishers[0])])
    {
        let old = e.capture.lookups[prior].client.peer_id.clone();
        let original = e.capture.lookups[next].client.peer_id.clone();
        let replace = |e: &mut Evidence, name: collective_transport::PeerId| {
            e.capture.lookups[next].client.peer_id = name.clone();
            for event in &mut e.events {
                if event.session == next as u64
                    && let Event::Dial { client, .. } = &mut event.kind
                {
                    *client = name.clone();
                }
            }
        };
        replace(&mut e, old);
        fails(&rules, &e, IDENTITY);
        replace(&mut e, original);
    }
}

#[test]
fn detects_serving_name_and_endpoint_overlap_and_forbidden_dials_before_proof() {
    let (rules, mut e) = fixture();
    let mut ids = rules
        .windows
        .iter()
        .enumerate()
        .filter_map(|(i, w)| matches!(w.server.scope, ContactScope::Private(_)).then_some(i));
    let (a, b) = (ids.next().unwrap(), ids.next().unwrap());
    let name = e.capture.lookups[a].target.server.peer_id.clone();
    let original = std::mem::replace(&mut e.capture.lookups[b].client.peer_id, name);
    fails(&rules, &e, IDENTITY);
    e.capture.lookups[b].client.peer_id = original;

    let address = e.capture.lookups[a].target.endpoint.clone();
    let original = std::mem::replace(&mut e.capture.lookups[b].target.endpoint, address);
    fails(&rules, &e, IDENTITY);
    e.capture.lookups[b].target.endpoint = original;
    for id in [a, 0] {
        let pos = e
            .events
            .iter()
            .position(|event| {
                event.session == id as u64 && matches!(event.kind, Event::Dial { .. })
            })
            .unwrap();
        let mut dial = e.events[pos].clone();
        if let Event::Dial { transport, .. } = &mut dial.kind {
            *transport = TransportKind::DirectTcp;
        }
        let prior = std::mem::replace(&mut e.events[pos], dial);
        fails(&rules, &e, DIRECT);
        e.events[pos] = prior;
    }
}

#[test]
fn different_credentials_do_not_excuse_reuse_of_the_underlying_connection_or_circuit() {
    let (rules, mut e) = fixture();
    let mut publications = rules
        .windows
        .iter()
        .enumerate()
        .filter_map(|(i, w)| matches!(w.activity, Activity::Publish(_)).then_some(i));
    let (a, b) = (publications.next().unwrap(), publications.next().unwrap());
    let first = e
        .capture
        .frames
        .iter()
        .find(|f| f.session == a as u64)
        .unwrap()
        .circuit
        .unwrap();
    let event = e
        .events
        .iter_mut()
        .find(|e| {
            e.session == b as u64
                && matches!(
                    e.kind,
                    Event::Circuit {
                        action: CircuitAction::Reused,
                        ..
                    }
                )
        })
        .unwrap();
    if let Event::Circuit { circuit, .. } = &mut event.kind {
        *circuit = first;
    }
    fails(&rules, &e, ISOLATION);

    let (rules, mut e) = fixture();
    let binding = e
        .tickets
        .iter()
        .find(|(_, t)| t.client == e.capture.lookups[a].client)
        .unwrap()
        .1
        .connection
        .clone();
    for (_, ticket) in &mut e.tickets {
        if ticket.client == e.capture.lookups[b].client {
            ticket.connection = binding.clone();
        }
    }
    fails(&rules, &e, ISOLATION);
}

#[test]
fn outsiders_and_private_identifiers_are_rejected_including_a_link_inside_a_valid_public_chunk() {
    let (rules, mut e) = fixture();
    let private = &rules.editions[3];
    let i = rules
        .windows
        .iter()
        .position(|w| w.server.scope == private.scope)
        .unwrap();
    let outsider = *e
        .telemetry
        .per_host
        .keys()
        .find(|id| !rules.members[&private.scope].contains(id))
        .unwrap();
    let original = std::mem::replace(&mut e.capture.lookups[i].from, outsider);
    fails(&rules, &e, PRIVATE);
    e.capture.lookups[i].from = original;

    let chunk = e
        .capture
        .frames
        .iter()
        .position(|f| f.session == 0 && f.kind == Frame::Chunk)
        .unwrap();
    let child = private
        .cids
        .iter()
        .find(|cid| *cid != &private.entry)
        .unwrap();
    let object = encode_object(
        std::slice::from_ref(child),
        b"public",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    for leak in [
        Bytes::copy_from_slice(private.entry.as_canonical_bytes()),
        Bytes::copy_from_slice(private.shard.as_canonical_bytes()),
        Bytes::copy_from_slice(e.capture.lookups[i].target.server.peer_id.as_bytes()),
        encode_shard_object_stream_frame(object.cid(), object.raw_bytes()),
    ] {
        e.capture.frames[chunk].bytes = leak;
        fails(&rules, &e, PRIVATE);
    }
}

#[test]
fn leaked_keys_and_extra_pin_fields_fail_with_only_run_local_diagnostics() {
    let (rules, mut e) = fixture();
    let i = e
        .capture
        .frames
        .iter()
        .position(|f| f.kind == Frame::Reply)
        .unwrap();
    for key in &rules.keys {
        e.capture.frames[i].bytes = Bytes::copy_from_slice(key.as_bytes());
        let reason = fails(&rules, &e, KEY);
        assert_eq!(
            reason,
            format!(
                "{KEY}: tor-only session 0 call {}",
                e.capture.frames[i].call
            )
        );
    }
    let (rules, mut e) = fixture();
    let request = e
        .attempts
        .iter_mut()
        .find(|a| a.op == collective_host::OP_ANNOUNCE_ROOT)
        .unwrap();
    let mut marked = request.payload.to_vec();
    marked.push(1); // local pin vs donated replica, not a wire field
    request.payload = marked.into();
    e.capture
        .frames
        .iter_mut()
        .find(|f| f.call == request.call_id && f.kind == Frame::Request)
        .unwrap()
        .bytes = request.payload.clone();
    fails(&rules, &e, KEY);
}

#[test]
fn a_clean_subset_of_the_trace_or_frame_log_is_not_a_clean_audit() {
    let (rules, mut e) = fixture();
    let reuse = e
        .events
        .iter()
        .position(|event| {
            matches!(
                event.kind,
                Event::Transfer {
                    kind: Some(collective_transport::CallKind::OpenStream),
                    ..
                }
            )
        })
        .unwrap();
    let event = e.events.remove(reuse);
    fails(&rules, &e, COVERAGE);
    e.events.insert(reuse, event);
    let last = e.events.pop().unwrap();
    fails(&rules, &e, COVERAGE);
    e.events.push(last);
    let lookup = e.capture.lookups.pop().unwrap();
    fails(&rules, &e, COVERAGE);
    e.capture.lookups.push(lookup);
    let attempt = e.attempts.pop().unwrap();
    fails(&rules, &e, COVERAGE);
    e.attempts.push(attempt);
    for kind in [Frame::Request, Frame::Reply, Frame::Chunk] {
        let i = e
            .capture
            .frames
            .iter()
            .position(|f| f.kind == kind)
            .unwrap();
        let frame = e.capture.frames.remove(i);
        fails(&rules, &e, COVERAGE);
        e.capture.frames.insert(i, frame);
    }
    let host = *e.telemetry.per_host.keys().next().unwrap();
    e.telemetry.per_host.get_mut(&host).unwrap().requests_failed += 1;
    fails(&rules, &e, COVERAGE);
    let counters = e.telemetry.per_host.get_mut(&host).unwrap();
    counters.requests_failed -= 1;
    counters.tor_circuits_reused += 1;
    fails(&rules, &e, COVERAGE);
}
