//! Supplemental ADR 0018 path reads. Only the publisher starts with the
//! snapshot. Each operation resolves from the root with no background
//! replication or competing traffic.

pub(crate) mod corpus;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::reader::Reader;
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::{
    CachePolicy, GetObjectRequest, Host, HostCapabilities, HostConfig, OP_GET_OBJECT, ReadError,
    ReadTelemetry,
};
use collective_object::{Cid, FormatPolicy, ObjectRef};
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig as SimHostConfig, HostContext, HostId,
    NetworkFaultHook, Simulator, TraceFingerprint,
};
use collective_transport::{CallKind, TransportKind};

use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::{SIMULATOR_VERSION, nanos_to_ms};

type Error = Box<dyn std::error::Error + Send + Sync>;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const COHORT: &str = "broadband";
const PROFILES: [(&str, TransportKind); 2] =
    [("direct", TransportKind::Sim), ("tor", TransportKind::Tor)];
const FIXTURE_ID: &str = "town-history-v1";
const DIRECTORY: &str = "town-history";
const FILE: &str = "town-history/page-07.txt";
const INPUTS: [(&str, &str, usize); 3] = [
    (FILE, "1890\n", 1024),
    ("town-history/page-08.txt", "1891\n", 1),
    ("atlas/legend.txt", "North\n", 1),
];

// Independent of the reader's traversal and the writer's batch ordering:
// root directory, town-history, file, data.
const PATH_CIDS: [&str; 4] = [
    "818120339cbc7fc5153fdf0107bcc7ed6109e9389b74952117c8614b721ec829854142",
    "818120912b8eb8ac3bce02f4fbe8691da9c7d6d9bbb57236b725058c85a12c4a105c87",
    "818120200eeeda90ffc5b82a64f6d51b2e933124f256a1bbb6172a9d5fcc0c16da5743",
    "818120abc5d14f014ac1e3d169aff0c04546bc895c62f4116cca506a395403eea2d5f5",
];
const LISTED_FILES: [(&str, &str); 2] = [
    ("page-07.txt", PATH_CIDS[2]),
    (
        "page-08.txt",
        "818120a1b9a537651403d8dea9b693e4ec85b95e01ab52490069dd6b7efea4615956b2",
    ),
];

struct Fixture {
    snapshot: Snapshot,
    content: Vec<u8>,
}

impl Fixture {
    fn build() -> Result<Self, Error> {
        let files = INPUTS.map(|(path, text, copies)| (path, text.as_bytes().repeat(copies)));
        let entries = files
            .each_ref()
            .map(|(path, bytes)| SnapshotEntry::File { path, bytes });
        let limits = SnapshotLimits {
            max_entries: 5,
            max_content_bytes: 8192,
        };
        let snapshot = build_snapshot(&entries, limits, DRAFT)?;
        if !snapshot.root().is_public() || snapshot.root().cid().to_text() != PATH_CIDS[0] {
            return Err(format!(
                "unexpected filesystem fixture root: {}",
                snapshot.root().cid()
            )
            .into());
        }
        let [(_, content), ..] = files;
        Ok(Self { snapshot, content })
    }

    fn to_json(&self) -> Json {
        let inputs = INPUTS.map(|(path, text, copies)| {
            object([
                ("path", Json::string(path)),
                ("text", Json::string(text)),
                ("copies", Json::uint(copies as u64)),
            ])
        });
        object([
            ("id", Json::string(FIXTURE_ID)),
            ("inputs", Json::Array(inputs.into())),
            (
                "root_cid",
                Json::string(self.snapshot.root().cid().to_text()),
            ),
            ("directory_path", Json::string(DIRECTORY)),
            (
                "listed_files",
                object(LISTED_FILES.map(|(name, cid)| (name, Json::string(cid)))),
            ),
            ("file_path", Json::string(FILE)),
            ("file_bytes", Json::uint(self.content.len() as u64)),
            ("file_sha256", Json::string(sha256_hex(&self.content))),
        ])
    }
}

struct Lookup {
    cid: Cid,
    raw: Option<Arc<[u8]>>,
    telemetry: ReadTelemetry,
    attempts: u64,
    failed_calls: u64,
    request_bytes: u64,
    reply_bytes: u64,
}

/// Record actual outbound calls independently of the application's lookups.
struct ReadLog {
    publisher: HostId,
    calls: Mutex<Vec<FaultCallContext>>,
    lookups: Mutex<Vec<Lookup>>,
}

impl NetworkFaultHook for ReadLog {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.calls
            .lock()
            .expect("call log poisoned")
            .push(call.clone());
        FaultDecision::PassThrough
    }
}

impl ReadLog {
    fn new(publisher: HostId) -> Self {
        Self {
            publisher,
            calls: Mutex::default(),
            lookups: Mutex::default(),
        }
    }

    fn take_lookups(&self) -> Vec<Lookup> {
        std::mem::take(&mut *self.lookups.lock().expect("lookup log poisoned"))
    }

    fn take_requests(
        &self,
        reader: &HostContext,
        transport: TransportKind,
    ) -> Result<Vec<Cid>, Error> {
        let calls = std::mem::take(&mut *self.calls.lock().expect("call log poisoned"));
        let mut requests = Vec::new();
        for call in calls {
            if call.from_host != reader.host_id()
                || call.to_host != self.publisher
                || call.kind != CallKind::Request
                || call.op != OP_GET_OBJECT
                || call.transport != transport
            {
                return Err(format!("unexpected call: {} over {}", call.op, call.transport).into());
            }
            requests.push(GetObjectRequest::decode(&call.payload)?.cid().clone());
        }
        Ok(requests)
    }
}

#[derive(Clone)]
struct Session {
    ctx: HostContext,
    reader: Arc<Host>,
    log: Arc<ReadLog>,
    transport: TransportKind,
}

impl Session {
    fn new(
        ctx: HostContext,
        source: &HostContext,
        log: &Arc<ReadLog>,
        transport: TransportKind,
        retries: u32,
        cache: CachePolicy,
    ) -> Result<Self, Error> {
        let reader = Arc::new(host(&ctx, retries, cache)?);
        reader.set_known_peers([source.peer_id().clone()]);
        Ok(Self {
            ctx,
            reader,
            log: Arc::clone(log),
            transport,
        })
    }

    async fn fetch(&self, cid: &Cid) -> Result<Arc<[u8]>, ReadError> {
        let before = self.ctx.transport().telemetry();
        let result = self.reader.fetch_object_bytes(cid).await;
        let after = self.ctx.transport().telemetry();
        let (raw, telemetry) = match &result {
            Ok(object) => (Some(Arc::clone(&object.raw_bytes)), object.telemetry),
            Err(error) => (None, *error.telemetry()),
        };
        self.log
            .lookups
            .lock()
            .expect("lookup log poisoned")
            .push(Lookup {
                cid: cid.clone(),
                raw,
                telemetry,
                attempts: after.requests_sent - before.requests_sent,
                failed_calls: after.requests_failed - before.requests_failed,
                request_bytes: after.tx_bytes - before.tx_bytes,
                reply_bytes: after.rx_bytes - before.rx_bytes,
            });
        result.map(|object| object.raw_bytes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    ColdList,
    FirstOpen,
    RepeatRead,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::ColdList => "cold_list",
            Self::FirstOpen => "first_open",
            Self::RepeatRead => "repeat_read",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    phase: Phase,
    latency_ns: u64,
    lookups: Vec<String>,
    requests: Vec<String>,
    local_hits: u64,
    tx_bytes: u64,
    rx_bytes: u64,
}

impl Observation {
    fn check(&self) -> Result<(), Error> {
        let (path, remote) = match self.phase {
            Phase::ColdList => (&PATH_CIDS[..2], &PATH_CIDS[..2]),
            Phase::FirstOpen => (&PATH_CIDS[..], &PATH_CIDS[2..]),
            Phase::RepeatRead => (&PATH_CIDS[..], &[][..]),
        };
        if self.lookups != path || self.requests != remote {
            return Err(
                format!("unexpected object lookups or GetObject requests: {self:?}").into(),
            );
        }
        if self.local_hits != (path.len() - remote.len()) as u64 {
            return Err(format!("unexpected cache hits: {}", self.local_hits).into());
        }
        Ok(())
    }

    fn to_json(&self) -> Json {
        let cids = |ids: &[String]| Json::Array(ids.iter().map(Json::string).collect());
        object([
            ("verified", Json::Bool(true)),
            ("latency_ns", Json::uint(self.latency_ns)),
            ("verified_objects", Json::uint(self.lookups.len() as u64)),
            ("lookup_cids", cids(&self.lookups)),
            ("local_hits", Json::uint(self.local_hits)),
            ("remote_fetches", Json::uint(self.requests.len() as u64)),
            ("requested_cids", cids(&self.requests)),
            ("tx_bytes", Json::uint(self.tx_bytes)),
            ("rx_bytes", Json::uint(self.rx_bytes)),
            ("wire_bytes", Json::uint(self.tx_bytes + self.rx_bytes)),
        ])
    }
}

async fn measure(
    phase: Phase,
    session: &Session,
    root: &ObjectRef,
    content: &[u8],
) -> Result<Observation, Error> {
    let source = session.clone();
    let mut reader = Reader::new(root.clone(), DRAFT, async move |cid| {
        source.fetch(cid).await
    })?;
    let ctx = &session.ctx;
    let before = ctx.transport().telemetry();
    let start = session.reader.clock().now();
    match phase {
        Phase::ColdList => {
            let listing = reader.list(DIRECTORY).await?;
            let entries = listing.entries();
            if entries.len() != LISTED_FILES.len()
                || !entries
                    .iter()
                    .zip(LISTED_FILES)
                    .all(|(entry, (name, cid))| {
                        entry.name == name
                            && entry.kind == EntryKind::File
                            && entry.child.is_public()
                            && entry.child.cid().to_text() == cid
                    })
            {
                return Err("wrong directory listing".into());
            }
        }
        Phase::FirstOpen | Phase::RepeatRead => {
            if reader.read_file(FILE).await? != content {
                return Err("wrong file contents".into());
            }
        }
    }
    let latency_ns = session.reader.clock().now().as_nanos() - start.as_nanos();
    let after = ctx.transport().telemetry();
    if phase == Phase::RepeatRead && before != after {
        return Err("fully cached read used the network".into());
    }
    let fetches = session.log.take_lookups();
    if ctx.store().live_object_cids() != fetches.iter().map(|f| f.cid.clone()).collect() {
        return Err("reader cache does not match the verified path".into());
    }
    let observation = Observation {
        phase,
        latency_ns,
        lookups: fetches.iter().map(|f| f.cid.to_text()).collect(),
        requests: session
            .log
            .take_requests(ctx, session.transport)?
            .iter()
            .map(Cid::to_text)
            .collect(),
        local_hits: fetches.iter().map(|f| f.telemetry.local_hits).sum(),
        tx_bytes: after.tx_bytes - before.tx_bytes,
        rx_bytes: after.rx_bytes - before.rx_bytes,
    };
    observation.check()?;
    let remote_fetches = fetches
        .iter()
        .map(|f| f.telemetry.remote_fetches)
        .sum::<u64>();
    if after.requests_sent - before.requests_sent != remote_fetches
        || observation.requests.len() as u64 != remote_fetches
        || observation.rx_bytes
            != fetches
                .iter()
                .map(|f| f.telemetry.bytes_fetched)
                .sum::<u64>()
    {
        return Err("wire traffic disagrees with verified fetches".into());
    }
    Ok(observation)
}

fn host(ctx: &HostContext, retries: u32, cache: CachePolicy) -> Result<Host, Error> {
    let capabilities = HostCapabilities::new(
        ctx.clock_arc(),
        ctx.rng_source_arc(),
        ctx.tasks().child_group(),
        ctx.transport_arc(),
        ctx.store_arc(),
    );
    let config = HostConfig::new(ctx.peer_id().clone())
        .with_max_retries_per_peer(retries)
        .with_cache_policy(cache);
    let host = Host::new(config, capabilities);
    host.start()?;
    Ok(host)
}

fn run_seed(
    sim: &mut Simulator,
    config: &SimHostConfig,
    transport: TransportKind,
    fixture: &Fixture,
) -> Result<(TraceFingerprint, Vec<Observation>), Error> {
    let source = sim.add_host(config.clone())?;
    let ctx = sim.add_host(config.clone())?;
    let publisher = host(&source, 0, CachePolicy::Opportunistic)?;
    let log = Arc::new(ReadLog::new(source.host_id()));
    let session = Session::new(ctx, &source, &log, transport, 0, CachePolicy::Opportunistic)?;
    if !source.register_handler(publisher.peer_handler()) {
        return Err("could not register filesystem publisher".into());
    }
    sim.add_fault_hook(log);
    let (root, objects) = fixture.snapshot.clone().into_parts();
    let content = fixture.content.clone();
    let observations = sim.block_on(async move {
        publisher
            .write_objects(objects, std::slice::from_ref(root.cid()))
            .await?;
        let mut results = Vec::new();
        for phase in [Phase::ColdList, Phase::FirstOpen, Phase::RepeatRead] {
            let sample = measure(phase, &session, &root, &content)
                .await
                .map_err(|e| format!("{}: {e}", phase.name()))?;
            results.push(sample);
        }
        session.reader.shutdown();
        publisher.shutdown();
        Ok::<_, Error>(results)
    })??;
    Ok((sim.trace_fingerprint(), observations))
}

/// Pin both inputs once for all policies, seeds and replay passes.
struct Links(BTreeMap<&'static str, LoadedLinkProfile>);

impl Links {
    fn load() -> Result<Self, Error> {
        Self::from_dir(Path::new("scenarios/profiles"))
    }

    fn from_dir(dir: &Path) -> Result<Self, Error> {
        let mut profiles = BTreeMap::new();
        for (name, _) in PROFILES {
            let path = dir.join(format!("{name}.json"));
            let profile = LoadedLinkProfile::from_path(&path)?;
            if profile.config.name != name {
                return Err(format!("expected profile {name} in '{}'", path.display()).into());
            }
            profiles.insert(name, profile);
        }
        Ok(Self(profiles))
    }

    fn broadband(&self, name: &str, budget: u64) -> Result<(&str, SimHostConfig), Error> {
        let profile = self.0.get(name).ok_or("unknown filesystem link profile")?;
        let (link, reachability) = profile.config.resolve_cohort(Some(COHORT), None)?;
        let config = SimHostConfig::new(budget)
            .with_network_profile(link)
            .with_reachability(reachability);
        Ok((&profile.sha256, config))
    }

    fn hashes(&self) -> Json {
        Json::Object(
            self.0
                .iter()
                .map(|(&name, profile)| (name.into(), Json::string(&profile.sha256)))
                .collect(),
        )
    }
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let fixture = Fixture::build()?;
    let mut profiles = BTreeMap::new();
    let mut summary = format!(
        "Filesystem reads (public draft, simulated, replay checked): {FIXTURE_ID} {}\n\
         profile seed operation verified latency_ms objects local remote tx_bytes rx_bytes\n",
        fixture.snapshot.root().cid()
    );
    let links = Links::load()?;
    for (name, transport) in PROFILES {
        let (profile_sha256, config) = links.broadband(name, 1 << 20)?;
        let mut runs = Vec::new();
        for &seed in seeds {
            let run = || {
                run_seed(
                    &mut Simulator::with_seed(seed),
                    &config,
                    transport,
                    &fixture,
                )
                .map_err(|e| format!("{name} / seed {seed}: {e}"))
            };
            let first = run()?;
            if first != run()? {
                return Err(format!("{name} / seed {seed}: filesystem replay mismatch").into());
            }
            let (trace, observations) = first;
            let mut phases = BTreeMap::new();
            for sample in observations {
                writeln!(
                    summary,
                    "{name} {seed} {} yes {:.3} {} {} {} {} {}",
                    sample.phase.name(),
                    nanos_to_ms(sample.latency_ns),
                    sample.lookups.len(),
                    sample.local_hits,
                    sample.requests.len(),
                    sample.tx_bytes,
                    sample.rx_bytes
                )?;
                phases.insert(sample.phase.name().to_owned(), sample.to_json());
            }
            runs.push(object([
                ("seed", Json::uint(seed)),
                ("trace_fingerprint", Json::string(trace.to_hex())),
                ("phases", Json::Object(phases)),
            ]));
        }
        profiles.insert(
            name.to_owned(),
            object([
                ("link_profile_sha256", Json::string(profile_sha256)),
                ("runs", Json::Array(runs)),
            ]),
        );
    }
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("filesystem_read")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("fixture", fixture.to_json()),
            ("cohort", Json::string(COHORT)),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("profiles", Json::Object(profiles)),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    print!("{summary}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use collective_sim::SimFaultAction;

    #[test]
    fn corrupt_response_or_wrong_plaintext_aborts_the_run() {
        let mut fixture = Fixture::build().unwrap();
        let config = SimHostConfig::new(1 << 20);
        let mut sim = Simulator::with_seed(1000);
        sim.inject_next_fault(
            None,
            None,
            Some(OP_GET_OBJECT),
            SimFaultAction::bit_flip(0, 1),
        );
        let error = run_seed(&mut sim, &config, TransportKind::Sim, &fixture).unwrap_err();
        assert!(error.to_string().contains("integrity mismatch"), "{error}");

        // The peer now supplies authentic bytes, but not the expected page.
        fixture.content[0] ^= 1;
        let error = run_seed(
            &mut Simulator::with_seed(1000),
            &config,
            TransportKind::Sim,
            &fixture,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("first_open: wrong file contents"),
            "{error}"
        );
    }

    #[test]
    fn same_count_sibling_substitution_and_cached_requests_fail_the_audit() {
        let (_, mut samples) = run_seed(
            &mut Simulator::with_seed(1000),
            &SimHostConfig::new(1 << 20),
            TransportKind::Sim,
            &Fixture::build().unwrap(),
        )
        .unwrap();
        samples[1].requests[0] = LISTED_FILES[1].1.to_owned();
        assert!(samples[1].check().is_err());
        samples[2].requests.push(PATH_CIDS[0].to_owned());
        assert!(samples[2].check().is_err());
    }
}
