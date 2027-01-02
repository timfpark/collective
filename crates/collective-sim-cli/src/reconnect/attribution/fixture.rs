//! Fresh fingerprint-only simulators. Reuse the scoped-role listeners and
//! channel proofs, never the exhaustive reconnect capture or fault hook.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_host::{
    CachePolicy, CommitOptions, DagNode, Host, ObjectEncryption, PublishAccessEnvelope,
    PublishOptions,
};
use collective_object::{Cid, CompressionCodec, ObjectKey, WriteEncryption};
use collective_runtime::{DeterministicRngExt, InstantNs};
use collective_sim::{HostConfig, HostContext, SimConfig, Simulator, TraceMode};
use collective_transport::{
    ClientRole, ContactScope, PeerId, ProofDirection, ScopedPeer, ServingRole,
};

use super::observer::Transcript;
use super::transport::{Listener, Visit};
use super::{Error, GAP, GROUP, PEERS, ROUNDS, Run, Schedule, Study, Traffic, Truth};
use crate::config::LinkProfileConfig;
use crate::dag_workload::encode_fixture_node;
use crate::read_sim::host;
use crate::reconnect::evidence::{Change, Channels, Statements, peer};
use crate::reconnect::network::Service;
use crate::reconnect::{END, STORAGE_BYTES};

const DIRECT: ContactScope = ContactScope::PublicDirect;
const TOR: ContactScope = ContactScope::PublicTorOnly;

/// Only the outer envelope of each logical action is announced. The
/// second envelope changes membership without changing the commit.
async fn edition(author: &Host, members: [ObjectKey; 2]) -> Result<[Cid; 2], Error> {
    let (page, child) = author.encode_dag_node(
        &DagNode::leaf(b"synthetic page"),
        CompressionCodec::NONE,
        ObjectEncryption::Keyed,
    )?;
    let (root, reference) = author.encode_dag_node(
        &DagNode::branch([("page", child)]),
        CompressionCodec::NONE,
        ObjectEncryption::Keyed,
    )?;
    let tree = author
        .publish_dag(vec![page, root], reference, &PublishOptions::new())
        .await?;
    let grant = PublishAccessEnvelope::for_draft_recipients([members[0].clone()]);
    let saved = author
        .commit_edition(
            vec![],
            tree.root_ref,
            "generated release",
            &CommitOptions::new()
                .with_record_local_tip(false)
                .with_pin_roots(true)
                .with_access_envelope(grant),
        )
        .await?;
    let grant = PublishAccessEnvelope::for_draft_recipients(members);
    let (_, update) = author.encode_access_envelope(&saved.commit_ref, &grant)?;
    let added = author
        .publish_access_envelope(&update.envelope, true)
        .await?;
    let original = saved.access_envelope.ok_or(GAP)?;
    if tree.objects_written != 2
        || saved.objects_written != 2
        || original.envelope.target_cid() != saved.commit_ref.cid()
        || added.envelope.target_cid() != saved.commit_ref.cid()
        || original.cid == added.cid
    {
        return Err(GAP.into());
    }
    Ok([original.cid, added.cid])
}

async fn prepare(hosts: Vec<HostContext>, authors: Vec<usize>) -> Result<Vec<[Cid; 2]>, Error> {
    let writers = hosts
        .iter()
        .map(|ctx| host(ctx, 0, CachePolicy::Disabled))
        .collect::<Result<Vec<_>, _>>()?;
    let mut entries = Vec::new();
    for (i, owner) in authors.into_iter().enumerate() {
        let mut random = hosts[owner].crypto_stream(&format!("role-privacy-v1/members/{i}"));
        let members = std::array::from_fn(|_| ObjectKey::from_array(random.fill_array()));
        entries.push(edition(&writers[owner], members).await?);
    }
    for (writer, ctx) in writers.into_iter().zip(hosts) {
        writer.shutdown();
        if ctx.transport().telemetry().total_wire_bytes() != 0 {
            return Err(GAP.into());
        }
    }
    Ok(entries)
}

fn check_roles(docs: &Statements, channels: &Channels) -> Result<(), Error> {
    let mut names = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    let mut keys = BTreeSet::new();
    for notice in &docs.issued {
        let body = notice.body();
        let [endpoint] = body.endpoints.as_slice() else {
            return Err(GAP.into());
        };
        if !names.insert(body.subject.peer_id.clone())
            || !keys.insert(&body.verification_key)
            || !endpoints.insert(endpoint.descriptor.as_bytes())
        {
            return Err("[INVARIANT_FAIL] serving identity or endpoint overlap".into());
        }
    }
    for (side, binding) in channels.issued.lock().expect("session proofs").iter() {
        if *side == ProofDirection::ServerToClient && !names.insert(binding.client.peer_id.clone())
        {
            return Err("[INVARIANT_FAIL] client window overlap".into());
        }
    }
    Ok(())
}

#[test]
fn role_privacy_rejects_overlapping_names_and_endpoints_even_before_sampling() {
    let public = peer(DIRECT, 1);
    let mut wrong = peer(TOR, 2);
    wrong.peer_id = public.peer_id.clone();
    for (other, address) in [(wrong, 2), (peer(DIRECT, 2), 1)] {
        let mut docs = Statements::new(&public);
        docs.issue(&public, 1, InstantNs::ZERO, END, Change::Contact(1));
        docs.issue(&other, 1, InstantNs::ZERO, END, Change::Contact(address));
        assert!(check_roles(&docs, &Channels::new(vec![])).is_err());
    }
}

fn traffic(hosts: &[HostContext], truth: &Truth, tapes: &[Transcript]) -> Result<Traffic, Error> {
    let mut total = Traffic {
        active_identities: truth.active.len() as u64,
        sampled_replies: tapes.iter().map(|t| t.replies.len() as u64).sum(),
        sampled_hints: tapes.iter().map(|t| t.hints.len() as u64).sum(),
        ..Traffic::default()
    };
    for ctx in hosts {
        let t = ctx.transport().telemetry();
        total.sent += t.requests_sent;
        total.dispatched += t.requests_received;
        total.unavailable += t.errors_not_found;
        total.timed_out += t.errors_timed_out + t.errors_cancelled;
        total.circuits += t.tor_circuits_opened;
        if !ctx.store().usage_snapshot().is_within_budget()
            || t.requests_failed != t.errors_not_found + t.errors_timed_out + t.errors_cancelled
            || t.streams_received != 0
            || t.tor_circuits_opened != t.tor_circuits_closed
        {
            return Err(GAP.into());
        }
    }
    Ok(total)
}

pub(super) fn run(
    study: Study,
    profile: &LinkProfileConfig,
    seed: u64,
    plan: &Schedule,
) -> Result<Run, Error> {
    let scopes: &[ContactScope] = match (study, profile.name.as_str()) {
        (Study::Holder, "tor") => &[TOR, ContactScope::Private(7)],
        (Study::Publisher, "direct") => &[DIRECT],
        (Study::Publisher, "tor") => &[TOR],
        (_, "dual") => &[DIRECT, TOR],
        _ => return Err("unsupported role privacy scope".into()),
    };
    let mut sim = Simulator::new(
        SimConfig::new(seed)
            .with_trace_mode(TraceMode::FingerprintOnly)
            .with_max_steps(100_000),
    );
    let cohort = if profile.name == "dual" {
        "fiber"
    } else {
        "broadband"
    };
    let (link, reachability) = profile.resolve_cohort(Some(cohort), None)?;
    let mut rng = sim.scenario_rng().derive_chacha("role-privacy-v1/contacts");
    let mut labels: Vec<_> = (0..=u8::MAX).collect();
    rng.shuffle(&mut labels);
    let mut docs = Statements::new(&peer(scopes[0], 0));
    let mut hosts = Vec::new();
    let mut contacts = Vec::new();
    for _ in 0..PEERS {
        let mut roles = Vec::new();
        let mut config = HostConfig::new(STORAGE_BYTES)
            .with_network_profile(link)
            .with_reachability(reachability);
        for &scope in scopes {
            let id = ScopedPeer {
                scope,
                role: ServingRole::Server,
                peer_id: PeerId::new(rng.fill_array::<16>().to_vec()),
            };
            let notice = docs.issue(
                &id,
                1,
                InstantNs::ZERO,
                END,
                Change::Contact(labels.pop().ok_or(GAP)?),
            );
            // An unscoped direct push exposes the public address label,
            // not the serving key. A Tor session never exposes this hint.
            if scope == DIRECT {
                let address = notice.body().endpoints[0].descriptor.as_bytes();
                config = config.with_peer_id(PeerId::new(address.to_vec()));
            }
            roles.push(notice);
        }
        hosts.push(sim.add_host(config)?);
        contacts.push(roles);
    }
    let channels = Channels::new(
        docs.issued
            .iter()
            .map(|n| &n.body().subject)
            .filter(|p| matches!(p.scope, ContactScope::Private(_)))
            .cloned()
            .collect(),
    );
    let docs = Arc::new(docs);
    let visits = plan.visits(study);
    let mut entries = if study == Study::Publisher {
        let authors = visits.iter().map(|visit| visit.provider).collect();
        sim.block_on(prepare(hosts.clone(), authors))??
    } else {
        Vec::new()
    }
    .into_iter();
    let sinks: Vec<_> = (0..PEERS)
        .map(|i| plan.sampled(i).then(|| Arc::new(Mutex::default())))
        .collect();
    let mut services = Vec::new();
    let mut pages = Vec::new();
    for collection in 0..2 {
        let mut random = sim
            .scenario_rng()
            .derive_chacha(&format!("role-privacy-v1/page/{collection}"));
        pages.push(Arc::new(encode_fixture_node(
            &DagNode::leaf(b"shared reference"),
            WriteEncryption::DraftAeadV1 {
                key: &ObjectKey::from_array(random.fill_array()),
                nonce: random.fill_array(),
            },
        )?));
    }
    for (side, &scope) in scopes.iter().enumerate() {
        for (site, ctx) in hosts.iter().enumerate() {
            // On single-transport publisher runs each provider serves the
            // opposite group's collection. Dual routes those same two pages
            // through separate public services.
            let collection = if scopes.len() == 1 {
                1 - site / GROUP
            } else {
                side
            };
            let target = &contacts[site][side];
            let listener = |acceptor| {
                Arc::new(Listener {
                    acceptor,
                    page: pages[collection].clone(),
                    clock: ctx.clock_arc(),
                    load: if study == Study::Holder {
                        plan.load[site]
                    } else {
                        [0; ROUNDS]
                    },
                    inbox: Mutex::default(),
                    sink: sinks[site].clone(),
                })
            };
            services.push(Service::with_handler(ctx, &docs, &channels, target, |a| {
                listener(Some(a))
            })?);
            if study == Study::Publisher && scope == DIRECT && !ctx.register_handler(listener(None))
            {
                return Err(GAP.into());
            }
        }
    }
    let mut reads = Vec::new();
    let mut pushes = Vec::new();
    for visit in visits {
        let (site, owner) = (visit.client, visit.provider);
        if plan.sampled(owner) || owner == site {
            return Err(GAP.into());
        }
        let side = if scopes.len() == 1 {
            0
        } else {
            visit.collection
        };
        let contact = &contacts[owner][side];
        let reader = Visit::new(&hosts[site], contact, &docs, &channels, ClientRole::Reader)?;
        let page = pages[visit.collection].cid().clone();
        let read = reader.read(page, visit.publication, sinks[site].clone());
        reads.push((hosts[owner].host_id(), sim.spawn_scenario(read)?));
        if let Some(action) = visit.publication {
            let author = Visit::new(
                &hosts[owner],
                &contacts[site][side],
                &docs,
                &channels,
                ClientRole::Publisher,
            )?;
            let job = author.publish(entries.next().ok_or(GAP)?, action);
            pushes.push((
                hosts[owner].clone(),
                contact.body().subject.clone(),
                sim.spawn_scenario(job)?,
            ));
        }
    }
    let truth = sim.block_on(async move {
        let mut truth = Truth::default();
        for (host, job) in reads {
            if truth
                .active
                .insert(job.await??, host)
                .is_some_and(|prior| prior != host)
            {
                return Err(GAP.into());
            }
        }
        for (ctx, server, job) in pushes {
            for entry in job.await?? {
                if truth.active.get(&server) != Some(&ctx.host_id())
                    || !ctx.store().durable_pinned_cids().contains(&entry)
                    || !ctx.store().contains_durable_object(&entry)
                    || truth.authors.insert(entry, server.clone()).is_some()
                {
                    return Err(GAP.into());
                }
            }
        }
        Ok::<_, Error>(truth)
    })??;
    for service in services {
        service.listener.withdraw();
    }
    sim.run_until_stalled()?;
    check_roles(&docs, &channels)?;
    let mut tapes = Vec::new();
    for (sink, ctx) in sinks.into_iter().zip(&hosts) {
        if let Some(sink) = sink {
            let tape = std::mem::take(&mut *sink.lock().expect("sampled role observations"));
            let expected = match study {
                Study::Holder => (6 * ROUNDS, 0),
                Study::Publisher => (2, 4),
            };
            let t = ctx.transport().telemetry();
            if (tape.replies.len(), tape.hints.len()) != expected
                || t.requests_succeeded != tape.replies.len() as u64
                || t.requests_received != tape.hints.len() as u64
            {
                return Err(GAP.into());
            }
            tapes.push(tape);
        }
    }
    let traffic = traffic(&hosts, &truth, &tapes)?;
    if traffic != study.expected_traffic(&profile.name)? {
        return Err(GAP.into());
    }
    Ok(Run {
        tapes,
        truth,
        traffic,
        trace: sim.trace_fingerprint(),
    })
}
