//! ADR 0021 I4. One paired return per case and seed. Only the driver knows
//! which key should be reachable, where the service moved and whether a
//! return is eligible. Both policies must prove a new connection.

pub(crate) mod attribution;
mod audit;
mod evidence;
mod network;
pub(crate) mod passive;
mod privacy;
mod reader;
mod report;

use std::sync::Arc;

use collective_host::contact::history::HistoryLimits;
use collective_runtime::{DurationNs, InstantNs};
use collective_sim::{HostConfig, NetworkProfile, SimFaultAction, Simulator, TraceFingerprint};
use collective_transport::{ContactLimits, ContactScope};

use crate::config::LoadedLinkProfile;
use audit::Traffic;
use evidence::{Change, Channels, Notice, Statements, peer};
use network::{Client, Contact, Service, UPDATE};
use reader::{Inputs, Observation};
pub(crate) use report::execute;

type Error = Box<dyn std::error::Error + Send + Sync>;

const CEDAR: u8 = 1;
const SUCCESSOR: u8 = 2;
const TENANT: u8 = 3;
const FORWARDER: u8 = 4;
const OLD_ADDRESS: u8 = 10;
const NEW_ADDRESS: u8 = 11;
const LAST_ADDRESS: u8 = 12;
const RIVAL_ADDRESS: u8 = 13;
const FEED_ADDRESS: u8 = 20;
const SLEEP: InstantNs = InstantNs(3_000_000_000);
const EXPIRY: InstantNs = InstantNs(5_000_000_000);
const CHANGE: InstantNs = InstantNs(6_000_000_000);
const RETURN: InstantNs = InstantNs(10_000_000_000);
const WINDOW: DurationNs = DurationNs::from_secs(5);
const DEADLINE: InstantNs = RETURN.saturating_add(WINDOW);
const END: InstantNs = InstantNs(60_000_000_000);
const STORAGE_BYTES: u64 = 16 * 1024;
const LIMITS: HistoryLimits = HistoryLimits {
    contact: ContactLimits {
        max_endpoints: 1,
        max_bytes: 256,
        max_lifetime: DurationNs::from_secs(60),
    },
    max_keys: 4,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Arm {
    Fixed,
    Scoped,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Unchanged,
    Move,
    Reassigned,
    Expiry,
    Reordered,
    Late,
    Conflict,
    Rotation,
    Withdrawal,
    Lost,
    Reintroduced,
}

const CASES: [(&str, Case); 11] = [
    ("unchanged", Case::Unchanged),
    ("move", Case::Move),
    ("old_address_reassigned", Case::Reassigned),
    ("sleep_through_expiry", Case::Expiry),
    ("reordered", Case::Reordered),
    ("delayed_past_deadline", Case::Late),
    ("conflict", Case::Conflict),
    ("planned_rotation", Case::Rotation),
    ("withdrawal", Case::Withdrawal),
    ("key_loss", Case::Lost),
    ("key_loss_reintroduced", Case::Reintroduced),
];

impl Case {
    fn eligible(self) -> bool {
        !matches!(self, Self::Conflict | Self::Withdrawal | Self::Lost)
    }
}

struct Network {
    config: HostConfig,
    scope: ContactScope,
    cohort: &'static str,
}

impl Network {
    fn new(profile: &LoadedLinkProfile, name: &str) -> Result<Self, Error> {
        let cohort = if name == "dual" { "fiber" } else { "broadband" };
        let (link, reachability) = profile.config.resolve_cohort(Some(cohort), None)?;
        let scope = match (name, &link) {
            ("direct", NetworkProfile::Direct(_)) => ContactScope::PublicDirect,
            ("tor", NetworkProfile::Tor { .. }) => ContactScope::PublicTorOnly,
            ("dual", NetworkProfile::Dual { .. }) => ContactScope::Private(7),
            _ => return Err(format!("unexpected reconnect profile {name}/{cohort}").into()),
        };
        let config = HostConfig::new(STORAGE_BYTES)
            .with_network_profile(link)
            .with_reachability(reachability)
            .with_max_concurrent_outbound(1)
            .with_max_concurrent_inbound(1);
        Ok(Self {
            config,
            scope,
            cohort,
        })
    }
}

/// Built once, outside both policies and their replays. All changes happen
/// while the laptop sleeps, independent of network speed or retry progress.
struct Plan {
    case: Case,
    inputs: Inputs,
    service: Option<Arc<Notice>>,
    tenant: Option<Arc<Notice>>,
    companions: Vec<Arc<Notice>>,
    updates: Vec<Arc<Notice>>,
    available: InstantNs,
}

impl Plan {
    fn new(scope: ContactScope, case: Case) -> Self {
        let old = peer(scope, CEDAR);
        let next = peer(scope, SUCCESSOR);
        let mut docs = Statements::new(&old);
        let expires = if case == Case::Expiry { EXPIRY } else { END };
        let initial = docs.issue(
            &old,
            1,
            InstantNs::ZERO,
            expires,
            Change::Contact(OLD_ADDRESS),
        );
        let forwarder = docs.issue(
            &peer(scope, FORWARDER),
            1,
            InstantNs::ZERO,
            END,
            Change::Contact(FEED_ADDRESS),
        );
        let mut companions = Vec::new();
        if matches!(scope, ContactScope::Private(_)) {
            for public in [ContactScope::PublicDirect, ContactScope::PublicTorOnly] {
                companions.push(docs.issue(
                    &peer(public, CEDAR),
                    1,
                    InstantNs::ZERO,
                    END,
                    Change::Contact(OLD_ADDRESS),
                ));
            }
        }
        let tenant = (case == Case::Reassigned).then(|| {
            docs.issue(
                &peer(scope, TENANT),
                1,
                CHANGE,
                END,
                Change::Contact(OLD_ADDRESS),
            )
        });
        let mut available = RETURN;
        let mut new_introduction = None;
        let mut updates = Vec::new();
        let service = match case {
            Case::Unchanged => Some(initial.clone()),
            Case::Withdrawal => {
                updates.push(docs.issue(&old, 2, CHANGE, END, Change::Withdraw));
                updates.push(initial.clone());
                None
            }
            Case::Rotation | Case::Lost | Case::Reintroduced => {
                let replacement = docs.issue(&next, 1, CHANGE, END, Change::Contact(OLD_ADDRESS));
                if case == Case::Reintroduced {
                    docs.introductions.push(next);
                    new_introduction = Some(replacement.clone());
                } else {
                    // Even a double-signed transition cannot undo trusted loss.
                    updates.push(docs.issue(&old, 2, CHANGE, END, Change::Rotate(next)));
                    updates.push(replacement.clone());
                }
                Some(replacement)
            }
            Case::Reordered | Case::Conflict => {
                let moved = docs.issue(&old, 2, CHANGE, END, Change::Contact(NEW_ADDRESS));
                let latest = docs.issue(
                    &old,
                    3,
                    CHANGE.saturating_add(DurationNs::from_secs(1)),
                    END,
                    Change::Contact(LAST_ADDRESS),
                );
                if case == Case::Conflict {
                    let rival = docs.issue(&old, 2, CHANGE, END, Change::Contact(RIVAL_ADDRESS));
                    updates.extend([moved.clone(), rival, latest]);
                    Some(moved)
                } else {
                    available = RETURN.saturating_add(DurationNs::from_secs(1));
                    updates.extend([latest.clone(), moved, latest.clone()]);
                    Some(latest)
                }
            }
            Case::Move | Case::Reassigned | Case::Expiry | Case::Late => {
                let address = if case == Case::Expiry {
                    OLD_ADDRESS
                } else {
                    NEW_ADDRESS
                };
                let contact = docs.issue(&old, 2, CHANGE, END, Change::Contact(address));
                if case == Case::Late {
                    available = DEADLINE.saturating_add(DurationNs::from_secs(1));
                }
                updates.push(contact.clone());
                Some(contact)
            }
        };
        let inputs = Inputs {
            statements: Arc::new(docs),
            initial,
            forwarder,
            loss_notice: matches!(case, Case::Lost | Case::Reintroduced),
            new_introduction,
        };
        Self {
            case,
            inputs,
            service,
            tenant,
            companions,
            updates,
            available,
        }
    }
}

#[derive(PartialEq, Eq)]
struct Run {
    trace: TraceFingerprint,
    observation: Observation,
    traffic: Traffic,
    other_live_sessions: usize,
    privacy: Option<privacy::Coverage>,
}

fn run(network: &Network, plan: &Plan, seed: u64, arm: Arm, audit: bool) -> Result<Run, Error> {
    let mut sim = Simulator::with_seed(seed);
    let tap = audit.then(|| privacy::start(&mut sim));
    let laptop = sim.add_host(network.config.clone())?;
    let library = sim.add_host(network.config.clone())?;
    let source = sim.add_host(network.config.clone())?;
    let mut admitted = vec![peer(network.scope, CEDAR), peer(network.scope, FORWARDER)];
    if plan.case == Case::Reassigned {
        // The new tenant is a member of the same pool, not the same peer.
        admitted.push(peer(network.scope, TENANT));
    }
    if matches!(plan.case, Case::Rotation | Case::Reintroduced) {
        admitted.push(peer(network.scope, SUCCESSOR));
    }
    let channels = Channels::new(admitted);
    let inputs = &plan.inputs;
    let docs = &inputs.statements;
    let serve = |ctx, notice| Service::bind(ctx, docs, &channels, notice, &[], InstantNs::ZERO);
    let original = serve(&library, &inputs.initial)?;
    let _feed = Service::bind(
        &source,
        docs,
        &channels,
        &inputs.forwarder,
        &plan.updates,
        plan.available,
    )?;
    // Two other services stay connected on the *same* mixed machine.
    // Changing the private listener must not close either public session.
    let mut live = Vec::new();
    for notice in &plan.companions {
        let service = serve(&library, notice)?;
        let clock = source.clock_arc();
        let contact = Contact::new(clock.clone(), docs, notice)?;
        let mut client = Client::new(&source, clock, contact.route.peer().scope, &channels)?;
        let route = contact.route.clone();
        let (client, session) = sim.block_on(async move {
            let session = client.dial(&route, SLEEP).await;
            (client, session)
        })?;
        live.push((service, contact, client, session?));
    }
    if plan.case == Case::Move {
        sim.inject_next_fault(
            Some(laptop.host_id()),
            Some(source.host_id()),
            Some(UPDATE),
            SimFaultAction::SilentDrop,
        );
    }
    let visit = laptop.spawn(reader::visit(
        laptop.clone(),
        inputs.clone(),
        channels.clone(),
        arm,
    ))?;
    sim.run_until(SLEEP)?;
    sim.sleep_host(laptop.host_id())?;
    sim.run_until(CHANGE)?;
    let mut listeners = Vec::new();
    let mut tenant_id = None;
    if plan.case != Case::Unchanged {
        original.listener.withdraw();
        if let Some(notice) = &plan.service {
            sim.run_until(InstantNs(notice.body().issued_at.0))?;
            listeners.push(serve(&library, notice)?);
        }
        if let Some(notice) = &plan.tenant {
            let tenant = sim.add_host(network.config.clone())?;
            tenant_id = Some(tenant.host_id());
            listeners.push(serve(&tenant, notice)?);
        }
    }
    sim.run_until(RETURN)?;
    sim.wake_host(laptop.host_id())?;
    let mut observation = sim.block_on(visit)???;
    for (_, contact, _, session) in &live {
        if !session.verified().uses(&contact.route) {
            return Err("changing one role interrupted another".into());
        }
    }
    let other_live_sessions = live.len();
    drop(live);
    sim.run_until_stalled()?;
    let privacy = if let Some(tap) = tap {
        let rules = privacy::Rules::for_return(
            plan,
            &observation,
            laptop.host_id(),
            library.host_id(),
            source.host_id(),
            tenant_id,
        )?;
        Some(privacy::Evidence::take(&mut sim, &channels, tap)?.inspect(&rules)?)
    } else {
        None
    };
    let traffic = audit::check(
        &sim,
        plan,
        &mut observation,
        laptop.host_id(),
        source.host_id(),
    )?;
    Ok(Run {
        trace: sim.trace_fingerprint(),
        observation,
        traffic,
        other_live_sessions,
        privacy,
    })
}
