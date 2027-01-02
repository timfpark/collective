//! Post-run ADR 0012/0021 audit. The scenario owns the pool rosters, window
//! boundaries and sensitive markers. Neither routing nor admission sees them.

mod events;
mod hygiene;
mod roles;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use collective_object::ObjectKey;
use collective_sim::{
    FaultCallContext, FaultDecision, HostId, NetworkFaultHook, NetworkTelemetrySnapshot,
    ScopedCapture, ScopedEvent, Simulator, TraceEventKind,
};
use collective_transport::{
    ClientRole, ContactRevision, ContactScope, ProofDirection, ScopedPeer, SessionBinding,
};

use super::{Case, Channels, Error, Network, Notice, Observation, Plan, Statements};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use hygiene::Checks;

const IDENTITY: &str = "identity_or_endpoint_overlap_count";
const PRIVATE: &str = "outsider_private_leak_count";
const KEY: &str = "wire_key_or_pin_leak_count";
const ISOLATION: &str = "circuit_isolation_violation_count";
const DIRECT: &str = "forbidden_direct_dials";
const COVERAGE: &str = "incomplete scoped coverage";
type Check<T = ()> = Result<T, &'static str>;

/// An independent view before faults, including calls which never dispatch.
#[derive(Default)]
pub(super) struct Tap(Mutex<Vec<FaultCallContext>>);

impl NetworkFaultHook for Tap {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.0.lock().expect("audit tap").push(call.clone());
        FaultDecision::PassThrough
    }
}

pub(super) fn start(sim: &mut Simulator) -> Arc<Tap> {
    sim.enable_scoped_capture();
    let tap = Arc::new(Tap::default());
    sim.add_fault_hook(tap.clone());
    tap
}

pub(super) struct Evidence {
    emitted: usize,
    events: Vec<ScopedEvent>,
    capture: ScopedCapture,
    attempts: Vec<FaultCallContext>,
    tickets: Vec<(ProofDirection, SessionBinding)>,
    telemetry: NetworkTelemetrySnapshot,
}

impl Evidence {
    pub(super) fn take(
        sim: &mut Simulator,
        channels: &Channels,
        tap: Arc<Tap>,
    ) -> Result<Self, Error> {
        if sim.active_transfer_count() != 0 || sim.active_tor_circuit_count() != 0 {
            return Err("scoped audit ended with live transfers or circuits".into());
        }
        let telemetry = sim.network_telemetry();
        if !telemetry.per_host.keys().copied().eq(sim.host_ids()) {
            return Err(format!("{COVERAGE}: host roster").into());
        }
        Ok(Self {
            emitted: sim
                .trace_events()
                .iter()
                .filter(|e| matches!(&e.event_kind, TraceEventKind::Custom(tag) if tag == "scoped"))
                .count(),
            events: sim.scoped_events(),
            capture: sim.take_scoped_capture().ok_or(COVERAGE)?,
            attempts: std::mem::take(&mut *tap.0.lock().expect("audit tap")),
            tickets: channels.issued.lock().expect("channel tickets").clone(),
            telemetry,
        })
    }
}

struct Update {
    cursor: u8,
    retry: bool,
    dropped: bool,
    reply: Option<(bool, Arc<Notice>)>,
}

enum Activity {
    Return,
    Feed(Vec<Update>),
    Read(roles::Edition),
    Publish(roles::Edition),
}

impl Activity {
    fn role(&self) -> ClientRole {
        match self {
            Self::Publish(_) => ClientRole::Publisher,
            _ => ClientRole::Reader,
        }
    }

    fn calls(&self) -> usize {
        match self {
            Self::Return => 0,
            Self::Feed(updates) => updates.len(),
            Self::Read(_) => 2,
            Self::Publish(_) => 1,
        }
    }
}

/// Each dial in these fixtures starts a fresh window. Calls *within*
/// one window must use its original channel, including retries.
struct Window {
    from: HostId,
    server: ScopedPeer,
    revision: ContactRevision,
    activity: Activity,
}

impl Window {
    fn new(from: HostId, notice: &Notice, activity: Activity) -> Self {
        Self {
            from,
            server: notice.body().subject.clone(),
            revision: ContactRevision {
                revision: notice.body().revision,
                body_id: notice.id.clone(),
            },
            activity,
        }
    }
}

pub(super) struct Rules {
    docs: Arc<Statements>,
    listeners: Vec<(HostId, Arc<Notice>)>,
    members: BTreeMap<ContactScope, Vec<HostId>>,
    windows: Vec<Window>,
    rejected_lookups: usize,
    editions: Vec<roles::Edition>,
    keys: Vec<ObjectKey>,
}

impl Rules {
    fn new(docs: Arc<Statements>) -> Self {
        Self {
            docs,
            listeners: Vec::new(),
            members: BTreeMap::new(),
            windows: Vec::new(),
            rejected_lookups: 0,
            editions: Vec::new(),
            keys: Vec::new(),
        }
    }

    pub(super) fn for_return(
        plan: &Plan,
        observation: &Observation,
        laptop: HostId,
        library: HostId,
        source: HostId,
        tenant: Option<HostId>,
    ) -> Result<Self, Error> {
        let inputs = &plan.inputs;
        let scope = inputs.initial.body().subject.scope;
        let mut rules = Self::new(inputs.statements.clone());
        let mut members = vec![laptop, library, source];
        rules.listeners.push((library, inputs.initial.clone()));
        rules.listeners.push((source, inputs.forwarder.clone()));
        for notice in &plan.companions {
            rules.listeners.push((library, notice.clone()));
            rules
                .windows
                .push(Window::new(source, notice, Activity::Return));
        }
        if plan.case != Case::Unchanged
            && let Some(notice) = &plan.service
        {
            rules.listeners.push((library, notice.clone()));
        }
        if let Some(notice) = &plan.tenant {
            // Reassignment is to another branch in this pool. It can receive
            // a dial but must not prove the remembered branch's identity.
            let id = tenant.ok_or(COVERAGE)?;
            members.push(id);
            rules.listeners.push((id, notice.clone()));
        }
        rules.members.insert(scope, members);

        let pulls = &observation.pulls;
        let tried_again = inputs.new_introduction.is_some()
            || pulls.last().is_some_and(|p| p.result != "timeout");
        if observation.lookups.len()
            != 2 + usize::from(!pulls.is_empty()) + usize::from(tried_again)
        {
            return Err("incomplete scoped coverage: local route selections".into());
        }
        for (i, (server, revision)) in observation.lookups.iter().enumerate() {
            if server.scope != scope
                || !rules
                    .docs
                    .issued
                    .iter()
                    .any(|n| n.body().subject == *server)
            {
                return Err(format!("{IDENTITY}: local contact lookup {i}").into());
            }
            let Some(revision) = revision else {
                rules.rejected_lookups += 1;
                continue;
            };
            let activity = if *server == inputs.forwarder.body().subject {
                let mut updates = Vec::new();
                let mut previous = None;
                for (i, pull) in pulls.iter().enumerate() {
                    let index = usize::from(pull.cursor);
                    let notice = plan.updates.get(index).ok_or(COVERAGE)?;
                    updates.push(Update {
                        cursor: pull.cursor,
                        retry: previous == Some(pull.cursor),
                        dropped: i == 0 && plan.case == Case::Move,
                        reply: (pull.result != "timeout")
                            .then(|| (index + 1 < plan.updates.len(), notice.clone())),
                    });
                    previous = Some(pull.cursor);
                }
                Activity::Feed(updates)
            } else {
                Activity::Return
            };
            rules.windows.push(Window {
                from: laptop,
                server: server.clone(),
                revision: revision.clone(),
                activity,
            });
        }
        Ok(rules)
    }
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Coverage {
    emitted: usize,
    inspected: usize,
    hosts: usize,
    listeners: usize,
    rejected_lookups: usize,
    dials: usize,
    handshakes: usize,
    established: usize,
    closed: usize,
    connection_reuses: usize,
    reused_streams: usize,
    publications: usize,
    advertisements: usize,
    requests: usize,
    dropped_requests: usize,
    replies: usize,
    chunks: usize,
    visible_links: usize,
    retries: usize,
    circuits: usize,
    circuit_reuses: usize,
    sent: u64,
    received: u64,
    checks: Checks,
    // Compare exact offers during replay, without publishing a payload digest.
    digest: [u8; 32],
}

impl Coverage {
    pub(super) fn json(&self) -> Json {
        let n = |v: usize| Json::uint(v as u64);
        object([
            ("emitted_events", n(self.emitted)),
            ("inspected_events", n(self.inspected)),
            ("hosts", n(self.hosts)),
            ("listeners", n(self.listeners)),
            ("lookups", n(self.dials + self.rejected_lookups)),
            ("rejected_lookups", n(self.rejected_lookups)),
            ("dials", n(self.dials)),
            ("failed_dials", n(self.dials - self.established)),
            ("handshakes", n(self.handshakes)),
            ("connections", n(self.established)),
            ("closed_sessions", n(self.closed)),
            ("connection_reuses", n(self.connection_reuses)),
            ("reused_streams", n(self.reused_streams)),
            ("publication_windows", n(self.publications)),
            ("advertisements", n(self.advertisements)),
            ("requests", n(self.requests)),
            ("dropped_requests", n(self.dropped_requests)),
            ("replies", n(self.replies)),
            ("chunks", n(self.chunks)),
            ("visible_links", n(self.visible_links)),
            ("retries", n(self.retries)),
            ("circuits", n(self.circuits)),
            ("circuit_reuses", n(self.circuit_reuses)),
            ("tx_bytes", Json::uint(self.sent)),
            ("rx_bytes", Json::uint(self.received)),
            (IDENTITY, self.checks.count(IDENTITY)),
            (PRIVATE, self.checks.count(PRIVATE)),
            (KEY, self.checks.count(KEY)),
            (ISOLATION, self.checks.count(ISOLATION)),
            (DIRECT, self.checks.count(DIRECT)),
            ("coverage", self.checks.coverage()),
        ])
    }
}

pub(super) fn shared_roles(network: &Network, seed: u64, moved: &Coverage) -> Result<Json, Error> {
    let run = || {
        let (rules, evidence, trace) = roles::exercise(network, seed)?;
        let coverage = evidence.inspect(&rules)?;
        let fixture = hygiene::fixture(&rules, &coverage, moved)?;
        Ok::<_, Error>((coverage, trace, fixture))
    };
    let sample = run()?;
    if sample != run()? {
        return Err("shared-role audit replay mismatch".into());
    }
    Ok(object([
        ("seed", Json::uint(seed)),
        ("trace_fingerprint", Json::string(sample.1.to_hex())),
        ("audit", sample.0.json()),
        ("privacy_hygiene", sample.2),
    ]))
}
