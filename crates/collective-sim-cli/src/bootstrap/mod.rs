//! ADR 0020 B2/B3. Only this driver owns the placement, schedule, failure
//! injections and expected path. Each arm starts in a new simulator.

mod audit;
mod gate;
mod reader;
mod report;
mod scoring;
mod session;

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::contact::{ContactBounds, Pool, SearchLimits};
use collective_host::{CachePolicy, Host, HostCapabilities, PeerOrder};
use collective_object::{
    Cid, CompressionCodec, SerializationCodec, WriteEncryption, encode_object_with_serialization,
};
use collective_runtime::{DurationNs, InstantNs, timeout};
use collective_sim::{
    HostConfig as SimHostConfig, HostContext, HostId, NetworkProfile, Simulator, TraceFingerprint,
};
use collective_storage::LocalStore;
use collective_transport::{PeerId, PeerTransport, ReachabilityMode, TransportKind};

use crate::config::LoadedLinkProfile;
use crate::fixture::{
    BookDraft, Collection, CollectionDraft, CollectionPublishOptions, LibraryEntity,
    PublishedCollection, publish_collection,
};
use crate::runner::workload_host_config;
use audit::{Audit, Traffic, Wire};
pub(crate) use gate::execute as execute_evidence;
use reader::{Hints, Read, Reader};
pub(crate) use report::execute;
use session::{CallerProof, Dialer, Gate, Server, contact, identity};

type Error = Box<dyn std::error::Error + Send + Sync>;

const READER: u8 = 0;
const PUBLISHER: u8 = 1;
const ANCHOR: u8 = 2;
const BRANCH: u8 = 3;
const SECOND: u8 = 4;
const BOOK: &str = "Town history";
const PAGES: [(u64, &[u8]); 2] = [(7, b"1890\n"), (8, b"1891\n")];
const STORAGE_BYTES: u64 = 64 * 1024;
const REQUEST_TIMEOUT: DurationNs = DurationNs::from_secs(2);
const VISIT_TIMEOUT: DurationNs = DurationNs::from_secs(30);
const RETRIES: u32 = 1;
const GOAL: usize = 3;
const LIMITS: SearchLimits = SearchLimits {
    bounds: ContactBounds {
        max_contact_bytes: 64,
        max_referrals: 3,
        lifetime: DurationNs::from_secs(600),
    },
    timeout: DurationNs::from_secs(6),
    max_control_bytes: 1024,
    attempt_bytes: session::ATTEMPT_BYTES,
    max_contacts: 12,
    max_per_source: 5,
    max_attempts: 8,
    max_pending: 6,
    max_concurrent: 1,
    max_depth: 3,
};

fn route(pool: Pool) -> TransportKind {
    match pool {
        Pool::Public => TransportKind::DirectTcp,
        Pool::TorOnly | Pool::Private(_) => TransportKind::Tor,
    }
}

fn path(pool: Pool) -> TransportKind {
    // Sim's direct path stands in for the policy's direct TCP endpoint.
    if pool == Pool::Public {
        TransportKind::Sim
    } else {
        TransportKind::Tor
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Anchor,
    Replacement,
    NoHints,
    Cycle,
    Outbound,
    NoHolder,
    MissingPage,
    NotListed,
    BadRoot,
    BadPage,
    InvalidLinks,
    Denied,
}

impl Case {
    fn volunteers(self, slot: u8) -> &'static [u8] {
        match (self, slot) {
            (Self::Cycle, ANCHOR) => &[PUBLISHER, SECOND],
            (Self::Outbound, ANCHOR) => &[],
            (_, ANCHOR) => &[BRANCH],
            (_, SECOND) => &[ANCHOR],
            _ => &[],
        }
    }
}

const CASES: &[(&str, Case)] = &[
    ("surviving_anchor", Case::Anchor),
    ("replacement", Case::Replacement),
    ("no_hints", Case::NoHints),
    ("biased_cycle", Case::Cycle),
    ("outbound_only", Case::Outbound),
    ("no_holder", Case::NoHolder),
    ("missing_page", Case::MissingPage),
    ("not_listed", Case::NotListed),
    ("corrupt_root", Case::BadRoot),
    ("corrupt_page", Case::BadPage),
    ("invalid_links", Case::InvalidLinks),
    ("denied", Case::Denied),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Cold,
    Independent,
    Sleeping,
    Returning,
    Retained,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Independent => "independent",
            Self::Sleeping => "sleeping",
            Self::Returning => "returning",
            Self::Retained => "retained",
        }
    }
}

#[derive(PartialEq, Eq)]
struct Visit {
    phase: Phase,
    at: InstantNs,
    page: u64,
    hints: Hints,
}

fn schedule(case: Case, pool: Pool) -> Vec<Visit> {
    let hint = |id| contact(pool, identity(pool, id), true);
    let other = match case {
        Case::Anchor | Case::Replacement | Case::Cycle => hint(ANCHOR),
        // A once-valid address predating the move behind NAT, not an offer.
        Case::Outbound => contact(pool, identity(pool, BRANCH), false),
        _ => hint(BRANCH),
    };
    let mut hints = BTreeMap::new();
    if case != Case::NoHints {
        hints.insert(1, vec![hint(PUBLISHER), other]);
    }
    if case != Case::NoHints && pool != Pool::Public {
        let mut direct = hint(ANCHOR);
        direct.endpoint.kind = TransportKind::DirectTcp;
        hints.insert(
            3,
            vec![
                direct,
                contact(Pool::Public, identity(Pool::Public, 5), true),
                contact(Pool::Private(8), identity(Pool::Private(8), 6), true),
            ],
        );
    }
    let visit = |phase, seconds, page, hints| Visit {
        phase,
        at: InstantNs::ZERO.saturating_add(DurationNs::from_secs(seconds)),
        page,
        hints,
    };
    let mut visits = vec![visit(
        Phase::Cold,
        1,
        if case == Case::NotListed { 9 } else { 7 },
        hints.clone(),
    )];
    if case == Case::Replacement {
        hints.insert(2, vec![hint(BRANCH)]);
        visits.extend([
            visit(Phase::Independent, 91, 7, hints.clone()),
            visit(Phase::Sleeping, 181, 8, Hints::new()),
            visit(Phase::Returning, 271, 8, Hints::new()),
            visit(Phase::Retained, 361, 7, hints),
        ]);
    }
    visits
}

fn host(ctx: &HostContext, transport: Arc<dyn PeerTransport>) -> Result<Host, Error> {
    let host = Host::new(
        workload_host_config(ctx.peer_id().clone())
            .with_peer_order(PeerOrder::Configured)
            .with_cache_policy(CachePolicy::OpportunisticDurable)
            .with_request_timeout(REQUEST_TIMEOUT)
            .with_max_retries_per_peer(RETRIES),
        HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            transport,
            ctx.store_arc(),
        ),
    );
    host.start()?;
    Ok(host)
}

struct Network {
    pool: Pool,
    config: SimHostConfig,
    direct: Option<SimHostConfig>,
}

impl Network {
    fn new(profile: &LoadedLinkProfile, pool: Pool, cohort: &str) -> Result<Self, Error> {
        let config = |name| -> Result<_, Error> {
            let (link, reachability) = profile.config.resolve_cohort(Some(name), None)?;
            Ok(SimHostConfig::new(STORAGE_BYTES)
                .with_network_profile(link)
                .with_reachability(reachability)
                .with_max_concurrent_outbound(1)
                .with_max_concurrent_inbound(1))
        };
        let config_for_pool = config(cohort)?;
        if !matches!(
            (pool, &config_for_pool.network_profile),
            (Pool::Public, Some(NetworkProfile::Direct(_)))
                | (
                    Pool::TorOnly | Pool::Private(_),
                    Some(NetworkProfile::Tor { .. })
                )
        ) {
            return Err("bootstrap pool must have exactly one permitted transport".into());
        }
        Ok(Self {
            pool,
            config: config_for_pool,
            direct: matches!(pool, Pool::Private(_))
                .then(|| config("direct"))
                .transpose()?,
        })
    }

    fn add(&self, sim: &mut Simulator, slot: u8, nat: bool) -> Result<HostContext, Error> {
        let mut config = self.config.clone().with_peer_id(identity(self.pool, slot));
        if nat {
            config = config.with_reachability(ReachabilityMode::NatRestricted);
        }
        Ok(sim.add_host_with_id(HostId::new(slot.into()), config)?)
    }
}

/// Prepare the independently retained store before destroying the publisher.
/// Never give the reader the publisher's book/page references.
async fn prepare(
    publisher: Host,
    source: HostContext,
    branch: HostContext,
    case: Case,
) -> Result<PublishedCollection, Error> {
    let mut book = BookDraft::new(BOOK);
    for (number, bytes) in PAGES {
        book = book.with_page(number, bytes);
    }
    let draft = CollectionDraft::new()
        .with_book(book)
        .with_book(BookDraft::new("Atlas").with_page(7, b"North\n"));
    let mut edition =
        publish_collection(&publisher, &draft, CollectionPublishOptions::public()).await?;
    if case == Case::InvalidLinks {
        let catalog = LibraryEntity::Collection(Collection::new(edition.book_refs.clone()));
        let config = publisher.config();
        let invalid = encode_object_with_serialization(
            &[],
            &catalog.payload()?,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &config.bounds,
            config.policy,
        )?;
        edition.root_ref = invalid.public_ref();
        publisher
            .write_objects([invalid], std::slice::from_ref(edition.root_ref.cid()))
            .await?;
    }
    audit::check_store(source.store(), Some(edition.root_ref.cid()))?;
    if case != Case::NoHolder {
        for cid in source.store().durable_object_cids() {
            if case == Case::MissingPage && &cid == edition.page_refs[BOOK][&7].cid() {
                continue;
            }
            let bytes = source
                .store()
                .get_durable_object(&cid)
                .ok_or("publisher lost an object")?;
            cid.verify_raw_bytes(&bytes)?;
            branch.store().put_object(&cid, bytes).await?;
        }
        branch.store().pin_object(edition.root_ref.cid()).await?;
        branch.store().flush().await?;
    }
    publisher.shutdown();
    Ok(edition)
}

fn serve(
    ctx: &HostContext,
    pool: Pool,
    approved: bool,
    volunteers: &[u8],
    share: bool,
) -> Result<Host, Error> {
    let host = host(ctx, ctx.transport_arc())?;
    let gate = Gate {
        pool,
        approved_caller: (matches!(pool, Pool::Private(_)) && approved).then(|| CallerProof {
            channel: identity(pool, READER),
            principal: PeerId::from_u64(100 + ctx.host_id().as_u64()),
        }),
    };
    let contacts = volunteers
        .iter()
        .map(|&id| contact(pool, identity(pool, id), true))
        .collect();
    let server = Server::new(&host, gate, contacts, share.then(|| host.peer_handler()))?;
    if !ctx.register_handler(Arc::new(server)) {
        return Err("could not register bootstrap volunteer".into());
    }
    Ok(host)
}

#[derive(PartialEq, Eq)]
struct Sample {
    visit: Visit,
    elapsed_ns: u64,
    read: Read,
    traffic: Traffic,
}

#[derive(PartialEq, Eq)]
struct Run {
    root: Cid,
    trace: TraceFingerprint,
    samples: Vec<Sample>,
}

fn run(mut sim: Simulator, network: &Network, case: Case, depth: usize) -> Result<Run, Error> {
    let pool = network.pool;
    let ctx = network.add(&mut sim, READER, true)?;
    let source = network.add(&mut sim, PUBLISHER, false)?;
    let anchor = network.add(&mut sim, ANCHOR, false)?;
    let branch = network.add(&mut sim, BRANCH, case == Case::Outbound)?;
    let second = network.add(&mut sim, SECOND, false)?;
    let publisher = host(&source, source.transport_arc())?;
    let edition = sim.block_on(prepare(publisher, source, branch.clone(), case))??;
    let mut hosts = vec![
        serve(&anchor, pool, true, case.volunteers(ANCHOR), false)?,
        serve(&second, pool, true, case.volunteers(SECOND), false)?,
    ];
    if case != Case::Outbound {
        hosts.push(serve(&branch, pool, case != Case::Denied, &[], true)?);
    }
    if let Some(direct) = &network.direct {
        // Live foreign endpoints in the mixed topology. Neither is a fallback.
        for (slot, scope, config) in [
            (5, Pool::Public, direct),
            (6, Pool::Private(8), &network.config),
        ] {
            let foreign = sim.add_host_with_id(
                HostId::new(slot.into()),
                config.clone().with_peer_id(identity(scope, slot)),
            )?;
            hosts.push(serve(&foreign, scope, true, &[], true)?);
        }
    }
    sim.depart_host(HostId::new(PUBLISHER.into()))?;
    if case == Case::Replacement {
        sim.depart_host(anchor.host_id())?;
    }

    let limits = SearchLimits {
        max_depth: depth,
        ..LIMITS
    };
    let wire = Arc::new(Wire::new(&ctx));
    let dialer = Arc::new(Dialer::new(wire.clone(), pool));
    let mut reader = Reader::new(host(&ctx, dialer.clone())?, limits, dialer)?;
    let mut audit = Audit::new(&mut sim, pool, &edition, case);
    let mut samples = Vec::new();
    for visit in schedule(case, pool) {
        sim.run_until(visit.at)?;
        match visit.phase {
            Phase::Sleeping => sim.sleep_host(branch.host_id())?,
            Phase::Returning => sim.wake_host(branch.host_id())?,
            _ => {}
        }
        let hints = visit.hints.clone();
        let root = edition.root_ref.clone();
        let page = visit.page;
        let clock = ctx.clock_arc();
        let (returned, result) = sim.block_on(async move {
            let result = timeout(
                &*clock,
                VISIT_TIMEOUT,
                reader.read(&root, BOOK, page, &hints),
            )
            .await;
            (reader, result)
        })?;
        reader = returned;
        let read = result??;
        let traffic = audit.check(&sim, &wire, &visit, &read, limits)?;
        samples.push(Sample {
            elapsed_ns: sim.now().saturating_duration_since(visit.at).as_nanos(),
            visit,
            read,
            traffic,
        });
    }
    for host in hosts {
        host.shutdown();
    }
    Ok(Run {
        root: edition.root_ref.cid().clone(),
        trace: sim.trace_fingerprint(),
        samples,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use collective_sim::SimFaultAction;

    #[test]
    fn audit_rejects_reader_advertisement_even_when_search_filters_self() {
        let mut sim = Simulator::with_seed(1000);
        let pool = Pool::Public;
        let reader = contact(pool, identity(pool, READER), true);
        let mut reply = vec![1];
        reply.extend(reader.endpoint.as_bytes());
        sim.inject_next_fault(
            None,
            Some(HostId::new(ANCHOR.into())),
            Some(session::INTRODUCE),
            SimFaultAction::ReturnBytes(reply.into()),
        );
        let network = Network {
            pool,
            config: SimHostConfig::new(STORAGE_BYTES),
            direct: None,
        };
        let error = run(sim, &network, Case::Anchor, LIMITS.max_depth)
            .err()
            .expect("audit accepted an unconsented advertisement");
        assert!(
            error.to_string().contains("reader advertisement"),
            "{error}"
        );
    }
}
