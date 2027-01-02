//! SCX R1 inputs. A retry must not shift later readers onto different
//! link draws. Freeze demand, latency and mobile loss on separate streams.

use std::collections::BTreeSet;

use collective_runtime::{DeterministicRng, DurationNs};
use collective_sim::{DropRate, Simulator};

use super::{Error, Json, SECOND, count, object, sha256_hex};
use crate::compare::product::fairness::COHORTS;
use crate::config::{
    HostileBehavior, HostilePeerGroupSpec, LinkProfileConfig, LoadedLinkProfile, ScenarioManifest,
};

pub(super) const PROVIDERS: [usize; 2] = [0, 1];
const FIRST_READER: usize = PROVIDERS.len() + COHORTS.len();
const WAVES_MS: [u64; 6] = [20_000, 32_000, 32_250, 50_000, 96_000, 143_000];

pub(crate) fn workload(seed: u64) -> Json {
    let mut targets = Simulator::with_seed(seed)
        .scenario_rng()
        .derive_chacha("scx-r1/requests");
    let mut requests = Vec::new();
    for at in WAVES_MS {
        for reader in FIRST_READER..FIRST_READER + COHORTS.len() {
            requests.push(object([
                ("at_ms", Json::uint(at)),
                ("reader_host", count(reader)),
                ("leaf_index", Json::uint(targets.gen_range_u64(0, 2))),
            ]));
        }
    }
    let roster = ["fiber", "fiber"]
        .into_iter()
        .chain(COHORTS)
        .chain(COHORTS)
        .enumerate()
        .map(|(id, cohort)| {
            let budget = match cohort {
                _ if id >= FIRST_READER => 0,
                "fiber" => 16 << 20,
                "mobile" => 512 << 10,
                _ => 2 << 20,
            };
            object([
                ("cohort", Json::string(cohort)),
                ("count", Json::uint(1)),
                ("storage_budget_bytes", Json::uint(budget)),
            ])
        })
        .collect::<Vec<_>>();
    object([
        ("schema_version", Json::uint(1)),
        ("name", Json::string("paired-service-v1")),
        ("max_steps", Json::uint(500_000)),
        ("tie_breaking", Json::string("strict")),
        ("trace_mode", Json::string("fingerprint_only")),
        (
            "windows",
            object([
                ("warmup_ms", Json::uint(15_000)),
                ("measurement_ms", Json::uint(145_000)),
                ("read_timeout_ms", Json::uint(9_000)),
            ]),
        ),
        (
            "hosts",
            object([
                ("count", count(roster.len())),
                ("cohorts", Json::Array(roster)),
                ("storage_budget_bytes", Json::uint(0)),
                ("cache_policy", Json::string("disabled")),
                ("reader_initial_cache", Json::string("empty")),
                ("peer_order", Json::string("configured")),
                ("hostile_peer_placement", Json::string("first")),
                ("request_timeout_ms", Json::uint(2_000)),
                ("max_retries_per_peer", Json::uint(1)),
                ("retry_backoff_base_ms", Json::uint(0)),
                ("retry_backoff_max_ms", Json::uint(0)),
                ("max_concurrent_outbound", Json::uint(2)),
                ("max_concurrent_inbound", Json::uint(16)),
            ]),
        ),
        (
            "dag",
            object([
                ("depth", Json::uint(1)),
                ("fan_out", Json::uint(2)),
                ("leaf_bytes", Json::uint(8192)),
                ("publish_mode", Json::string("public")),
                ("publisher_hosts", Json::Array(vec![count(PROVIDERS[0])])),
                (
                    "initial_replica_hosts",
                    Json::Array(vec![count(PROVIDERS[1])]),
                ),
                ("pin_published_roots", Json::Bool(true)),
            ]),
        ),
        (
            "replication",
            object([
                ("k_target", Json::uint(2)),
                (
                    "participating_hosts",
                    Json::Array((0..FIRST_READER).map(count).collect()),
                ),
                ("reconcile_interval_ms", Json::uint(16_000)),
                ("initial_jitter_max_ms", Json::uint(0)),
                ("wake_jitter_max_ms", Json::uint(0)),
                ("discover_roots_from_peers", Json::Bool(false)),
                ("announce_initial_roots", Json::Bool(true)),
            ]),
        ),
        (
            "edits",
            Json::Array(vec![object([
                ("at_ms", Json::uint(65_000)),
                ("editor_host", count(PROVIDERS[0])),
                ("leaf_index", Json::uint(0)),
                ("mutation", Json::string("in_place")),
                ("convergence_deadline_ms", Json::uint(25_000)),
            ])]),
        ),
        (
            "departures",
            Json::Array(vec![object([
                ("at_ms", Json::uint(115_000)),
                ("hosts", Json::Array(vec![count(PROVIDERS[0])])),
                ("repair_horizon_ms", Json::uint(15_000)),
            ])]),
        ),
        ("workload", object([("requests", Json::Array(requests))])),
    ])
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Draw {
    pub seed: u64,
    pub manifest: ScenarioManifest,
    pub links: LinkProfileConfig,
    pub mobile_loss_seconds: BTreeSet<u64>,
    workload_sha256: String,
    source_profile_sha256: String,
}

impl Draw {
    pub fn freeze(seed: u64, workload: &Json, profile: &LoadedLinkProfile) -> Result<Self, Error> {
        let text = workload.to_canonical_compact()?;
        let manifest = ScenarioManifest::parse_str(&text)?;
        let mut links = profile.config.clone();
        let sim = Simulator::with_seed(seed);
        let jitter = |label: &str, max: DurationNs, quantum: DurationNs| {
            let mut rng = sim.scenario_rng().derive_chacha(&format!("scx-r1/{label}"));
            let step = quantum.as_nanos().max(1);
            DurationNs::from_nanos(rng.gen_range_inclusive_u64(0, max.as_nanos() / step) * step)
        };
        // Use one seeded RTT per access class and one circuit setup/RTT.
        // The ordinary simulator samples per leg in dispatch order instead.
        let mut losses = sim.scenario_rng().derive_chacha("scx-r1/mobile-loss");
        let rate = links
            .cohorts
            .get("mobile")
            .ok_or("missing mobile line")?
            .link
            .drop_rate;
        let mobile_loss_seconds = (0..manifest.windows.t_end_ns() / SECOND)
            .filter(|_| rate.sample(&mut losses))
            .collect::<BTreeSet<_>>();
        for (name, spec) in &mut links.cohorts {
            let link = &mut spec.link;
            if spec.tor_circuit.is_some() || (name != "mobile" && !link.drop_rate.is_zero()) {
                return Err("unexpected per-cohort circuit or loss process".into());
            }
            link.base_rtt =
                link.base_rtt
                    .saturating_add(jitter(name, link.max_jitter, link.jitter_quantum));
            link.max_jitter = DurationNs::ZERO;
            link.drop_rate = DropRate::ZERO;
        }
        let circuit = &mut links.tor_circuit;
        if !circuit.drop_rate.is_zero() {
            return Err("unexpected circuit loss process".into());
        }
        circuit.base_rtt = circuit.base_rtt.saturating_add(jitter(
            "circuit-rtt",
            circuit.max_jitter,
            circuit.jitter_quantum,
        ));
        circuit.circuit_setup_delay = circuit.circuit_setup_delay.saturating_add(jitter(
            "circuit-setup",
            circuit.circuit_setup_jitter,
            circuit.jitter_quantum,
        ));
        circuit.max_jitter = DurationNs::ZERO;
        circuit.circuit_setup_jitter = DurationNs::ZERO;
        manifest.validate_against_profile(&links)?;
        Ok(Self {
            seed,
            manifest,
            links,
            mobile_loss_seconds,
            workload_sha256: sha256_hex(text.as_bytes()),
            source_profile_sha256: profile.sha256.clone(),
        })
    }

    pub fn inputs(&self) -> Json {
        let circuit = &self.links.tor_circuit;
        let rtts = self
            .links
            .cohorts
            .iter()
            .map(|(name, spec)| (name.clone(), Json::uint(spec.link.base_rtt.as_nanos())));
        let settings = object([
            ("profile", Json::string(&self.links.name)),
            (
                "source_profile_sha256",
                Json::string(&self.source_profile_sha256),
            ),
            ("model", Json::string("fixed-rtt-mobile-loss-seconds-v1")),
            ("rtt_ns", Json::Object(rtts.collect())),
            ("circuit_rtt_ns", Json::uint(circuit.base_rtt.as_nanos())),
            (
                "circuit_setup_ns",
                Json::uint(circuit.circuit_setup_delay.as_nanos()),
            ),
            (
                "mobile_loss_seconds",
                Json::Array(
                    self.mobile_loss_seconds
                        .iter()
                        .copied()
                        .map(Json::uint)
                        .collect(),
                ),
            ),
        ]);
        object([
            ("seed", Json::uint(self.seed)),
            ("workload_sha256", Json::string(&self.workload_sha256)),
            (
                "dag_generator_sha256",
                Json::string(sha256_hex(include_bytes!("../../dag_workload.rs"))),
            ),
            (
                "cohort_mapping_sha256",
                Json::string(sha256_hex(include_bytes!(
                    "../../compare/product/fairness/fixture.rs"
                ))),
            ),
            ("links", settings),
        ])
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Condition {
    Clean,
    Interruption,
    Replies,
    ProviderLoss,
}

impl Condition {
    pub const PAIRED: [(&str, Self); 4] = [
        ("no_fault", Self::Clean),
        ("interruption", Self::Interruption),
        ("invalid_and_silent_replies", Self::Replies),
        ("correlated_provider_loss", Self::ProviderLoss),
    ];

    /// The only additional slots. Neither their bytes nor their advertised
    /// holdings qualify as honest contributions or surviving copies.
    pub fn actors(self) -> Vec<HostilePeerGroupSpec> {
        if self != Self::Replies {
            return Vec::new();
        }
        [
            HostileBehavior::CorruptBytes {
                byte_offset: 0,
                xor_mask: 1,
                seed_objects: true,
            },
            HostileBehavior::SilentDrop,
        ]
        .into_iter()
        .map(|behavior| HostilePeerGroupSpec {
            count: 1,
            behavior,
            cohort: Some("fiber".into()),
            reachability_override: None,
            storage_budget_bytes: 1 << 20,
            include_in_honest_known_peers: true,
        })
        .collect()
    }
}
