//! Versioned JSON scenario manifest and network link profile loader
//! (ADRs 0005, 0007, and 0008).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::fs;
use std::path::Path;

use collective_host::{
    CachePolicy, DEFAULT_MAX_RETRIES_PER_PEER, DEFAULT_RECONCILE_INTERVAL,
    DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX, DEFAULT_RETRY_BACKOFF_BASE,
    DEFAULT_RETRY_BACKOFF_MAX, MAX_TRACKED_ROOTS_LIMIT, PeerOrder, RetireMode,
};
use collective_object::{CompressionCodec, ObjectBounds};
use collective_runtime::DurationNs;
use collective_sim::{
    DropRate, LinkProfile, NetworkProfile, SimFaultAction, TieBreakingMode, TorCircuitProfile,
    TraceMode,
};
use collective_transport::{Bytes, DEFAULT_CALL_TIMEOUT, ReachabilityMode, TransportError};
use sha2::{Digest, Sha256};

use crate::json::JsonValue;

/// Supported JSON schema version for scenario manifests and link profiles.
pub const SUPPORTED_SCHEMA_VERSION: u64 = 1;

const DEFAULT_PAGE_BYTES: usize = 4096;
const DEFAULT_DAG_LEAF_BYTES: usize = 4096;
const MAX_PAGES_PER_BOOK: u64 = 10_000;
const MAX_GENERATED_READS: u64 = 100_000;
const MAX_DAG_DEPTH: usize = 8;
const MAX_DAG_LEAVES: usize = 65_536;
/// Default bounded fan-in ceiling for intra-edition DAG sharing (`1` canonical
/// source + up to `15` cross-branch target references).
pub const DEFAULT_MAX_SHARING_FAN_IN: usize = 16;
/// Maximum allowed fan-in ceiling for intra-edition DAG sharing.
pub const MAX_SHARING_FAN_IN: usize = 64;
/// Maximum logical leaf payload bytes (2 MiB, safely under the 4 MiB draft raw
/// object ceiling after envelope, codec, and AEAD framing).
pub const MAX_DAG_LEAF_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_PREPEND_INSERT_BYTES: usize = 64;
const DEFAULT_STAGE2_READ_TIMEOUT_SECS: u64 = 45;

/// Error returned while loading or validating scenario/profile JSON configs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub message: String,
}

impl ConfigError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Compute the lowercase 64-character SHA-256 hex digest of `bytes`.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Transport mode declared by a link profile or per-cohort override.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileTransportMode {
    Direct,
    Tor,
    Dual { prefer_tor: bool },
}

/// Resolved cohort entry inside a [`LinkProfileConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CohortLinkSpec {
    pub link: LinkProfile,
    pub transport_mode: Option<ProfileTransportMode>,
    pub tor_circuit: Option<TorCircuitProfile>,
    pub reachability: Option<ReachabilityMode>,
}

/// Optional per-cohort access-link overrides declared on a `hosts.cohorts[]`
/// entry in a [`ScenarioManifest`], applied on top of the resolved
/// [`LinkProfileConfig`] cohort at runtime without mutating locked profile
/// files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CohortLinkOverrides {
    pub max_jitter: Option<DurationNs>,
    pub drop_rate: Option<DropRate>,
    pub mid_stream_drop_rate: Option<DropRate>,
}

impl CohortLinkOverrides {
    /// Apply any configured overrides onto `link` while preserving all
    /// unspecified parameters verbatim.
    #[must_use]
    pub const fn apply_to_link(&self, mut link: LinkProfile) -> LinkProfile {
        if let Some(max_jitter) = self.max_jitter {
            link = link.with_max_jitter(max_jitter);
        }
        if let Some(drop_rate) = self.drop_rate {
            link = link.with_drop_rate(drop_rate);
        }
        if let Some(mid_stream_drop_rate) = self.mid_stream_drop_rate {
            link = link.with_mid_stream_drop_rate(mid_stream_drop_rate);
        }
        link
    }
}

/// Versioned (`schema_version: 1`) network link profile configuration
/// (`direct`, `tor`, or mixed `dual`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkProfileConfig {
    pub name: String,
    pub description: Option<String>,
    pub sources: Vec<String>,
    pub transport_mode: ProfileTransportMode,
    pub tor_circuit: TorCircuitProfile,
    pub default_cohort: String,
    pub cohorts: BTreeMap<String, CohortLinkSpec>,
}

/// Loaded link profile paired with its exact file-bytes SHA-256 provenance hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedLinkProfile {
    pub config: LinkProfileConfig,
    pub sha256: String,
}

impl LoadedLinkProfile {
    /// Load, parse, and validate a link profile JSON file from `path`.
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        let raw_bytes = fs::read(path).map_err(|err| {
            ConfigError::new(format!(
                "failed to read link profile '{}': {err}",
                path.display()
            ))
        })?;
        let text = String::from_utf8(raw_bytes.clone()).map_err(|err| {
            ConfigError::new(format!(
                "link profile '{}' is not valid UTF-8: {err}",
                path.display()
            ))
        })?;
        let config = LinkProfileConfig::parse_str(&text).map_err(|err| {
            ConfigError::new(format!("invalid link profile '{}': {err}", path.display()))
        })?;
        Ok(Self {
            config,
            sha256: sha256_hex(&raw_bytes),
        })
    }
}

impl LinkProfileConfig {
    /// Parse and validate a link profile JSON document.
    pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
        let root = JsonValue::parse(input)
            .map_err(|err| ConfigError::new(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "link profile root")?;
        reject_unknown_keys(
            obj,
            "link profile root",
            &[
                "schema_version",
                "name",
                "description",
                "sources",
                "transport_mode",
                "prefer_tor",
                "tor_circuit",
                "default_cohort",
                "default_link",
                "cohorts",
            ],
        )?;

        let version = require_u64(obj, "schema_version", "link profile root")?;
        if version != SUPPORTED_SCHEMA_VERSION {
            return Err(ConfigError::new(format!(
                "unsupported link profile schema_version {version} (expected {SUPPORTED_SCHEMA_VERSION})"
            )));
        }

        let name = require_non_empty_str(obj, "name", "link profile root")?;
        let description = optional_str(obj, "description", "link profile root")?.map(str::to_owned);
        let sources = optional_string_list(obj, "sources", "link profile root")?;
        let transport_mode = parse_transport_mode(obj, "link profile root")?;

        let tor_circuit = match obj.get("tor_circuit") {
            Some(val) if !val.is_null() => {
                parse_tor_circuit(val, "tor_circuit", TorCircuitProfile::standard())?
            }
            _ => TorCircuitProfile::standard(),
        };

        let mut cohorts = BTreeMap::new();
        if let Some(default_link_val) = obj.get("default_link")
            && !default_link_val.is_null()
        {
            let spec = parse_cohort_link_spec(default_link_val, "default_link", tor_circuit)?;
            cohorts.insert("default".to_owned(), spec);
        }

        if let Some(cohorts_val) = obj.get("cohorts")
            && !cohorts_val.is_null()
        {
            let cohorts_obj = require_object(cohorts_val, "cohorts")?;
            for (cohort_name, spec_val) in cohorts_obj {
                if cohort_name.trim().is_empty() {
                    return Err(ConfigError::new("cohorts contains an empty cohort name"));
                }
                let spec = parse_cohort_link_spec(
                    spec_val,
                    &format!("cohorts.{cohort_name}"),
                    tor_circuit,
                )?;
                cohorts.insert(cohort_name.clone(), spec);
            }
        }

        if cohorts.is_empty() {
            return Err(ConfigError::new(
                "link profile must define at least one cohort via 'cohorts' or 'default_link'",
            ));
        }

        let default_cohort = match optional_str(obj, "default_cohort", "link profile root")? {
            Some(explicit) => {
                if !cohorts.contains_key(explicit) {
                    return Err(ConfigError::new(format!(
                        "default_cohort '{explicit}' is not defined in cohorts"
                    )));
                }
                explicit.to_owned()
            }
            None => {
                if cohorts.contains_key("default") {
                    "default".to_owned()
                } else if cohorts.len() == 1 {
                    cohorts.keys().next().expect("single cohort exists").clone()
                } else {
                    return Err(ConfigError::new(
                        "link profile with multiple cohorts must declare 'default_cohort'",
                    ));
                }
            }
        };

        Ok(Self {
            name: name.to_owned(),
            description,
            sources,
            transport_mode,
            tor_circuit,
            default_cohort,
            cohorts,
        })
    }

    /// Resolve a cohort's effective `(NetworkProfile, ReachabilityMode)`.
    pub fn resolve_cohort(
        &self,
        cohort_name: Option<&str>,
        reachability_override: Option<ReachabilityMode>,
    ) -> Result<(NetworkProfile, ReachabilityMode), ConfigError> {
        self.resolve_cohort_with_overrides(
            cohort_name,
            reachability_override,
            &CohortLinkOverrides::default(),
        )
    }

    /// Resolve a cohort's effective `(NetworkProfile, ReachabilityMode)` with
    /// optional per-cohort access-link overrides from `hosts.cohorts[]`.
    pub fn resolve_cohort_with_overrides(
        &self,
        cohort_name: Option<&str>,
        reachability_override: Option<ReachabilityMode>,
        link_overrides: &CohortLinkOverrides,
    ) -> Result<(NetworkProfile, ReachabilityMode), ConfigError> {
        let key = cohort_name.unwrap_or(&self.default_cohort);
        let spec = self.cohorts.get(key).ok_or_else(|| {
            ConfigError::new(format!(
                "cohort '{key}' is not defined in link profile '{}'",
                self.name
            ))
        })?;

        let link = link_overrides.apply_to_link(spec.link);
        let mode = spec.transport_mode.unwrap_or(self.transport_mode);
        let circuit = spec.tor_circuit.unwrap_or(self.tor_circuit);
        let network_profile = match mode {
            ProfileTransportMode::Direct => NetworkProfile::Direct(link),
            ProfileTransportMode::Tor => NetworkProfile::Tor {
                access_link: link,
                circuit,
            },
            ProfileTransportMode::Dual { prefer_tor } => NetworkProfile::Dual {
                access_link: link,
                circuit,
                prefer_tor,
            },
        };

        let reachability = match reachability_override.or(spec.reachability) {
            Some(explicit) => explicit,
            None => network_profile.resolve_default_reachability(ReachabilityMode::PublicDirect),
        };

        Ok((network_profile, reachability))
    }
}

/// Scenario timing windows and read timeout deadline (`T_read_max`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScenarioWindows {
    pub warmup: DurationNs,
    pub measurement: DurationNs,
    pub read_timeout: DurationNs,
}

impl ScenarioWindows {
    /// End of warmup window (`t_warm`), in exact nanoseconds.
    #[must_use]
    pub const fn t_warm_ns(&self) -> u64 {
        self.warmup.as_nanos()
    }

    /// End of measurement window (`t_end = t_warm + measurement`), in exact
    /// nanoseconds.
    #[must_use]
    pub const fn t_end_ns(&self) -> u64 {
        self.warmup
            .as_nanos()
            .saturating_add(self.measurement.as_nanos())
    }

    /// Return `true` if a read initiated at `at_ns` is eligible under ADR
    /// 0008's warmup and end-of-run truncation rules
    /// (`t_warm <= at_ns && at_ns + T_read_max <= t_end`).
    #[must_use]
    pub const fn is_read_eligible(&self, at_ns: u64) -> bool {
        if at_ns < self.t_warm_ns() {
            return false;
        }
        match at_ns.checked_add(self.read_timeout.as_nanos()) {
            Some(deadline) => deadline <= self.t_end_ns(),
            None => false,
        }
    }
}

/// Initial local-store cache population for non-publisher honest readers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReaderInitialCache {
    /// ADR 0008 Stage 1 cold reader holding only the trusted collection root
    /// `R1` (and access envelope `E1`, if published) locally before fetching
    /// `B1 -> P1` remotely.
    #[default]
    RootOnly,
    /// Explicit empty-store reader starting with zero objects locally
    /// (fetches `R1` / `E1` remotely in addition to `B1 -> P1`).
    Empty,
}

/// Placement of hostile peers relative to honest peers in `known_peers` when
/// `PeerOrder::Configured` is selected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HostilePeerPlacement {
    First,
    #[default]
    Last,
}

/// Concrete resolved configuration for one honest host slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HonestHostSpec {
    pub index: usize,
    pub name: Option<String>,
    pub cohort: Option<String>,
    pub storage_budget_bytes: u64,
    pub reachability_override: Option<ReachabilityMode>,
    pub link_overrides: CohortLinkOverrides,
    pub cache_policy: CachePolicy,
    pub max_concurrent_outbound: Option<usize>,
    pub max_concurrent_inbound: Option<usize>,
}

/// Global honest-host cluster configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostsSpec {
    pub honest_hosts: Vec<HonestHostSpec>,
    pub default_storage_budget_bytes: u64,
    pub peer_order: PeerOrder,
    pub hostile_peer_placement: HostilePeerPlacement,
    pub request_timeout: DurationNs,
    pub max_retries_per_peer: u32,
    pub retry_backoff_base: DurationNs,
    pub retry_backoff_max: DurationNs,
    pub reader_initial_cache: ReaderInitialCache,
}

/// Book fixture specification inside a Stage 1 library collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookSpec {
    pub title: String,
    pub page_count: u64,
    pub page_bytes: usize,
    pub explicit_pages: BTreeMap<u64, String>,
}

impl BookSpec {
    /// Return all sorted page numbers defined by this book.
    #[must_use]
    pub fn page_numbers(&self) -> Vec<u64> {
        let mut pages = BTreeSet::new();
        for p in 1..=self.page_count {
            pages.insert(p);
        }
        for &p in self.explicit_pages.keys() {
            pages.insert(p);
        }
        pages.into_iter().collect()
    }

    /// Return `true` if `page` exists in this book.
    #[must_use]
    pub fn has_page(&self, page: u64) -> bool {
        (page >= 1 && page <= self.page_count) || self.explicit_pages.contains_key(&page)
    }
}

/// Encryption and access-envelope mode for collection fixture publishing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FixturePublishMode {
    #[default]
    Public,
    Keyed,
    KeyedEnvelope,
}

/// Collection fixture parameters for Stage 1 publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectionSpec {
    pub books: Vec<BookSpec>,
    pub publish_mode: FixturePublishMode,
    pub page_compression: CompressionCodec,
    pub pin_published_roots: bool,
    pub publisher_hosts: Vec<usize>,
    pub initial_replica_hosts: Vec<usize>,
}

impl CollectionSpec {
    /// Return all honest host indices holding the initial durable collection
    /// copy at `t = 0`.
    #[must_use]
    pub fn initial_holder_hosts(&self) -> BTreeSet<usize> {
        let mut holders = BTreeSet::new();
        holders.extend(self.publisher_hosts.iter().copied());
        holders.extend(self.initial_replica_hosts.iter().copied());
        holders
    }

    /// Return every `(book_title, page_number)` pair in canonical sorted order.
    #[must_use]
    pub fn all_targets(&self) -> Vec<(String, u64)> {
        let mut targets = Vec::new();
        for book in &self.books {
            for page in book.page_numbers() {
                targets.push((book.title.clone(), page));
            }
        }
        targets
    }
}

/// Adversarial behavior injected for a hostile peer group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostileBehavior {
    CorruptBytes {
        byte_offset: usize,
        xor_mask: u8,
        seed_objects: bool,
    },
    ReturnTampered {
        payload: Vec<u8>,
    },
    SilentDrop,
    Tarpit {
        initial_delay: DurationNs,
        per_chunk_delay: DurationNs,
        chunk_bytes: usize,
        total_chunks: usize,
    },
    MalformedResponse,
    OversizedResponse {
        extra_bytes: usize,
    },
    Fail(TransportError),
}

impl HostileBehavior {
    /// Return `true` if the hostile peer's local store should be seeded with
    /// valid published objects so its `PeerHandler` returns real bytes for
    /// in-transit corruption.
    #[must_use]
    pub const fn needs_seeded_objects(&self) -> bool {
        matches!(
            self,
            Self::CorruptBytes {
                seed_objects: true,
                ..
            }
        )
    }

    /// Convert this behavior into a [`SimFaultAction`].
    #[must_use]
    pub fn to_fault_action(&self) -> SimFaultAction {
        match self {
            Self::CorruptBytes {
                byte_offset,
                xor_mask,
                ..
            } => SimFaultAction::bit_flip(*byte_offset, *xor_mask),
            Self::ReturnTampered { payload } => {
                SimFaultAction::ReturnBytes(Bytes::copy_from_slice(payload))
            }
            Self::SilentDrop => SimFaultAction::SilentDrop,
            Self::Tarpit {
                initial_delay,
                per_chunk_delay,
                chunk_bytes,
                total_chunks,
            } => SimFaultAction::Tarpit {
                initial_delay: *initial_delay,
                per_chunk_delay: *per_chunk_delay,
                chunk_bytes: *chunk_bytes,
                total_chunks: *total_chunks,
            },
            Self::MalformedResponse => SimFaultAction::MalformedResponse,
            Self::OversizedResponse { extra_bytes } => SimFaultAction::oversized(*extra_bytes),
            Self::Fail(err) => SimFaultAction::Fail(*err),
        }
    }
}

/// Configuration for a group of hostile peers added alongside honest hosts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostilePeerGroupSpec {
    pub count: usize,
    pub behavior: HostileBehavior,
    pub cohort: Option<String>,
    pub reachability_override: Option<ReachabilityMode>,
    pub storage_budget_bytes: u64,
    pub include_in_honest_known_peers: bool,
}

/// Explicit cross-branch shared-leaf rule mapping one canonical leaf index to
/// one or more target leaf indices under distinct parent branches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedLeafRule {
    pub source: usize,
    pub targets: Vec<usize>,
}

/// Explicit cross-branch shared-interior-subtree rule mapping one canonical
/// interior branch prefix (`2 <= depth < dag.depth`) to one or more target
/// prefixes at the exact same depth with equal leaf span and distinct parent
/// branches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedSubtreeRule {
    pub source: Vec<usize>,
    pub targets: Vec<Vec<usize>>,
}

/// Bounded opt-in intra-edition DAG sharing configuration for [`DagSpec`]
/// (ADR 0008, ADR 0014).
///
/// Supports both explicit deterministic regression rules (`shared_leaves`,
/// `shared_subtrees`) and seeded parameterized sharing (`leaf_share_bps`,
/// `subtree_share_bps`, `subtree_depth`) for highly shared DAG-diamond
/// workloads, bounded by `max_fan_in`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSharingSpec {
    pub shared_leaves: Vec<SharedLeafRule>,
    pub shared_subtrees: Vec<SharedSubtreeRule>,
    pub leaf_share_bps: u64,
    pub subtree_share_bps: u64,
    pub subtree_depth: Option<usize>,
    pub max_fan_in: usize,
}

impl DagSharingSpec {
    /// Return `true` if this sharing configuration uses seeded parameterized
    /// sharing (`leaf_share_bps > 0` or `subtree_share_bps > 0`).
    #[must_use]
    pub const fn uses_rng(&self) -> bool {
        self.leaf_share_bps > 0 || self.subtree_share_bps > 0
    }
}

/// Generic synthetic Merkle DAG workload specification (ADR 0008 Stage 2).
///
/// Models representative file/directory tree and shared-DAG shapes
/// parameterized by depth, fan-out, leaf payload sizes, encryption mode, and
/// optional bounded intra-edition sharing using schema-agnostic
/// `collective_host::DagNode` (`Leaf` / key-sorted `Branch`, entity `0x85`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSpec {
    pub depth: usize,
    pub fan_out: usize,
    pub leaf_count: usize,
    pub min_leaf_bytes: usize,
    pub max_leaf_bytes: usize,
    pub publish_mode: FixturePublishMode,
    pub leaf_compression: CompressionCodec,
    pub pin_published_roots: bool,
    pub publisher_hosts: Vec<usize>,
    pub initial_replica_hosts: Vec<usize>,
    pub sharing: Option<DagSharingSpec>,
}

impl DagSpec {
    /// Return all honest host indices holding the initial durable DAG copy at
    /// `t = 0`.
    #[must_use]
    pub fn initial_holder_hosts(&self) -> BTreeSet<usize> {
        let mut holders = BTreeSet::new();
        holders.extend(self.publisher_hosts.iter().copied());
        holders.extend(self.initial_replica_hosts.iter().copied());
        holders
    }
}

/// Dataset declared by a scenario manifest (`collection` and `dag` are
/// mutually exclusive; exactly one is required).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatasetSpec {
    Collection(CollectionSpec),
    Dag(DagSpec),
}

impl DatasetSpec {
    /// Return the configured publisher host indices.
    #[must_use]
    pub fn publisher_hosts(&self) -> &[usize] {
        match self {
            Self::Collection(c) => &c.publisher_hosts,
            Self::Dag(d) => &d.publisher_hosts,
        }
    }

    /// Return all honest host indices holding the initial durable dataset copy
    /// at `t = 0`.
    #[must_use]
    pub fn initial_holder_hosts(&self) -> BTreeSet<usize> {
        match self {
            Self::Collection(c) => c.initial_holder_hosts(),
            Self::Dag(d) => d.initial_holder_hosts(),
        }
    }

    /// Return whether published edition roots should be pinned by default.
    #[must_use]
    pub const fn pin_published_roots(&self) -> bool {
        match self {
            Self::Collection(c) => c.pin_published_roots,
            Self::Dag(d) => d.pin_published_roots,
        }
    }

    /// Return the encryption / access-envelope publish mode.
    #[must_use]
    pub const fn publish_mode(&self) -> FixturePublishMode {
        match self {
            Self::Collection(c) => c.publish_mode,
            Self::Dag(d) => d.publish_mode,
        }
    }

    /// Return all addressable read targets in canonical sorted order.
    #[must_use]
    pub fn all_read_targets(&self) -> Vec<ReadTarget> {
        match self {
            Self::Collection(c) => c
                .all_targets()
                .into_iter()
                .map(|(book, page)| ReadTarget::BookPage { book, page })
                .collect(),
            Self::Dag(d) => (0..d.leaf_count)
                .map(|leaf_index| ReadTarget::DagLeaf { leaf_index })
                .collect(),
        }
    }
}

/// Target item addressed by a reader workload attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadTarget {
    BookPage { book: String, page: u64 },
    DagLeaf { leaf_index: usize },
}

/// Deterministic honest-host subset selector shared by `departures` and
/// `sleep_outages`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostSelectionSpec {
    /// Explicit deduplicated honest host indices.
    Explicit(Vec<usize>),
    /// Seeded deterministic fraction of honest hosts in basis points
    /// (`1..=10_000`), optionally forcing inclusion of the original publisher.
    Fraction {
        fraction_bps: u64,
        include_original_publisher: bool,
    },
}

/// Stage 2 background Merkle DAG replication schedule block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationScheduleSpec {
    pub enabled: bool,
    pub k_target: usize,
    pub reconcile_interval: DurationNs,
    pub initial_jitter_max: DurationNs,
    pub wake_jitter_max: DurationNs,
    pub participating_hosts: Vec<usize>,
    pub host_budgets: BTreeMap<usize, u64>,
    pub volunteer_all_tracked_roots: bool,
    pub volunteer_hosts: BTreeSet<usize>,
    pub discover_roots_from_peers: bool,
    pub accept_announced_roots: bool,
    pub auto_track_published_roots: bool,
    pub announce_initial_roots: bool,
    pub max_tracked_roots: usize,
    pub warmup_convergence_window: DurationNs,
}

/// Scheduled permanent host departure wave and repair horizon `W_repair`
/// (ADR 0008 Dimension 2 Durability).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DepartureEventSpec {
    pub at_ns: u64,
    pub repair_horizon_ns: u64,
    pub selection: HostSelectionSpec,
    pub k_target_override: Option<usize>,
}

/// Scheduled temporary laptop sleep / wake outage interval (with optional
/// repeating diurnal period and per-host seeded stagger).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SleepOutageSpec {
    pub selection: HostSelectionSpec,
    pub sleep_at_ns: u64,
    pub duration_ns: u64,
    pub repeat_interval_ns: Option<u64>,
    pub until_ns: u64,
    pub stagger_max_ns: u64,
}

/// Target leaf or subtree selected by a scheduled Stage 2 DAG edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditTargetSpec {
    LeafIndex(usize),
    SeededRandomLeaf,
    SubtreePrefix(Vec<usize>),
}

/// Deterministic payload mutation applied to each target leaf during an edit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EditMutationSpec {
    /// Modify bytes in place without changing leaf byte length.
    #[default]
    InPlace,
    /// Generate a fresh deterministic replacement payload of optional target
    /// byte length (defaults to current leaf length).
    Replace { new_leaf_bytes: Option<usize> },
    /// Prepend `insert_bytes` deterministic bytes at the start of the leaf
    /// (byte-shifting insertion per ADR 0008).
    PrependInsert { insert_bytes: usize },
}

/// Scheduled quiet-background Merkle DAG edit event (`R1 -> R2`) with
/// convergence deadline `W_edit_max` (ADR 0008 Dimension 4 Edit Cost).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditEventSpec {
    pub at_ns: u64,
    pub convergence_deadline_ns: u64,
    pub editor_host: usize,
    pub target: EditTargetSpec,
    pub mutation: EditMutationSpec,
    pub pin_new_root: Option<bool>,
    pub announce: bool,
    pub allow_remote_fetch: bool,
    pub allow_concurrent_reads: bool,
}

/// Scheduled edition unpinning / garbage-collection retirement event
/// (ADR 0008 Dimension 3 Hosting Cost).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionRetirementSpec {
    pub at_ns: u64,
    pub edition: usize,
    pub hosts: Option<Vec<usize>>,
    pub mode: RetireMode,
    pub untrack_root: bool,
    pub grace_period_ns: u64,
    pub remove_from_u_corpus: bool,
}

/// Explicit scheduled read attempt (book/page on `collection` or `leaf_index`
/// on `dag`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplicitReadRequest {
    pub at_ns: u64,
    pub reader_host: usize,
    pub target: ReadTarget,
}

/// Target selection strategy for periodic workload generation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TargetSelection {
    #[default]
    RoundRobin,
    SeededRandom,
}

/// Periodic workload generator across `[start_ns, end_ns]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodicWorkloadSpec {
    pub reader_hosts: Vec<usize>,
    pub interval_ns: u64,
    pub start_ns: u64,
    pub end_ns: u64,
    pub max_reads: Option<u64>,
    pub target_selection: TargetSelection,
}

/// Seeded uniform-random workload generator across `[start_ns, end_ns]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RandomWorkloadSpec {
    pub reader_hosts: Vec<usize>,
    pub count: u64,
    pub start_ns: u64,
    pub end_ns: u64,
}

/// Reader workload schedule combining explicit and/or generated read attempts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadSpec {
    pub requests: Vec<ExplicitReadRequest>,
    pub periodic: Option<PeriodicWorkloadSpec>,
    pub random: Option<RandomWorkloadSpec>,
}

/// Versioned (`schema_version: 1`) simulation scenario manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScenarioManifest {
    pub name: String,
    pub suite: String,
    pub description: Option<String>,
    pub sources: Vec<String>,
    pub seed_set_id: Option<String>,
    pub seeds: Option<Vec<u64>>,
    pub tie_breaking: TieBreakingMode,
    pub trace_mode: TraceMode,
    pub max_steps: Option<u64>,
    pub windows: ScenarioWindows,
    pub hosts: HostsSpec,
    pub dataset: DatasetSpec,
    pub hostile_peers: Vec<HostilePeerGroupSpec>,
    pub workload: Option<WorkloadSpec>,
    pub replication: Option<ReplicationScheduleSpec>,
    pub departures: Vec<DepartureEventSpec>,
    pub sleep_outages: Vec<SleepOutageSpec>,
    pub edits: Vec<EditEventSpec>,
    pub edition_retirements: Vec<EditionRetirementSpec>,
}

impl ScenarioManifest {
    /// Borrow the generic synthetic [`DagSpec`] if this manifest uses `dag`.
    #[must_use]
    pub const fn dag(&self) -> Option<&DagSpec> {
        match &self.dataset {
            DatasetSpec::Dag(d) => Some(d),
            DatasetSpec::Collection(_) => None,
        }
    }

    /// Return the effective replication target `k_target` (defaulting to
    /// [`DEFAULT_REPLICATION_K_TARGET`] when `replication` is absent).
    #[must_use]
    pub fn effective_k_target(&self) -> usize {
        self.replication
            .as_ref()
            .map_or(DEFAULT_REPLICATION_K_TARGET, |r| r.k_target)
    }

    /// Return `true` if this scenario schedules a reader workload, activating
    /// ADR 0008 Dimension 1 (Opening Speed) scoring. Focused Stage 2 scenarios
    /// without a `workload` block leave `opening_speed` tagged
    /// `not_yet_active`, whereas a declared `workload` stays `active` even if
    /// all reads fail.
    #[must_use]
    pub const fn has_opening_speed(&self) -> bool {
        self.workload.is_some()
    }

    /// Return `true` if this scenario schedules at least one permanent host
    /// departure wave, activating ADR 0008 Dimension 2 (Durability) scoring.
    #[must_use]
    pub fn has_stage2_durability(&self) -> bool {
        !self.departures.is_empty()
    }

    /// Return `true` if this scenario schedules at least one Merkle DAG edit,
    /// activating ADR 0008 Dimension 4 (Edit Cost) scoring.
    #[must_use]
    pub fn has_stage2_edit_cost(&self) -> bool {
        !self.edits.is_empty()
    }

    /// Return `true` if this scenario exercises Stage 2 datasets or lifecycle
    /// schedules (`dag`, `replication`, `departures`, `sleep_outages`, `edits`,
    /// or `edition_retirements`), activating ADR 0008 Dimension 3
    /// (Hosting Cost) scoring while keeping Stage 1 `collection`-only smoke
    /// scenarios compatible with `scorecard/baselines/smoke-stage1.json`.
    #[must_use]
    pub fn has_stage2_hosting_cost(&self) -> bool {
        matches!(self.dataset, DatasetSpec::Dag(_))
            || self.replication.is_some()
            || !self.departures.is_empty()
            || !self.sleep_outages.is_empty()
            || !self.edits.is_empty()
            || !self.edition_retirements.is_empty()
    }
}

/// Loaded scenario manifest paired with its exact file-bytes SHA-256 provenance
/// hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedScenario {
    pub manifest: ScenarioManifest,
    pub sha256: String,
}

impl LoadedScenario {
    /// Load, parse, and validate a scenario manifest JSON file from `path`.
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        let raw_bytes = fs::read(path).map_err(|err| {
            ConfigError::new(format!(
                "failed to read scenario manifest '{}': {err}",
                path.display()
            ))
        })?;
        let text = String::from_utf8(raw_bytes.clone()).map_err(|err| {
            ConfigError::new(format!(
                "scenario manifest '{}' is not valid UTF-8: {err}",
                path.display()
            ))
        })?;
        let manifest = ScenarioManifest::parse_str(&text).map_err(|err| {
            ConfigError::new(format!(
                "invalid scenario manifest '{}': {err}",
                path.display()
            ))
        })?;
        Ok(Self {
            manifest,
            sha256: sha256_hex(&raw_bytes),
        })
    }
}

impl ScenarioManifest {
    /// Parse and validate a scenario manifest JSON document.
    pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
        let root = JsonValue::parse(input)
            .map_err(|err| ConfigError::new(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "scenario manifest root")?;
        reject_unknown_keys(
            obj,
            "scenario manifest root",
            &[
                "schema_version",
                "name",
                "suite",
                "description",
                "sources",
                "seed_set_id",
                "seeds",
                "tie_breaking",
                "trace_mode",
                "max_steps",
                "windows",
                "hosts",
                "collection",
                "dag",
                "hostile_peers",
                "workload",
                "replication",
                "departures",
                "sleep_outages",
                "edits",
                "edition_retirements",
            ],
        )?;

        let version = require_u64(obj, "schema_version", "scenario manifest root")?;
        if version != SUPPORTED_SCHEMA_VERSION {
            return Err(ConfigError::new(format!(
                "unsupported scenario manifest schema_version {version} (expected {SUPPORTED_SCHEMA_VERSION})"
            )));
        }

        let name = require_non_empty_str(obj, "name", "scenario manifest root")?.to_owned();
        let suite = optional_str(obj, "suite", "scenario manifest root")?
            .unwrap_or("custom")
            .to_owned();
        if suite.trim().is_empty() {
            return Err(ConfigError::new("suite must not be empty"));
        }
        let description =
            optional_str(obj, "description", "scenario manifest root")?.map(str::to_owned);
        let sources = optional_string_list(obj, "sources", "scenario manifest root")?;
        let seed_set_id = match optional_str(obj, "seed_set_id", "scenario manifest root")? {
            None => None,
            Some(s) if s.trim().is_empty() => {
                return Err(ConfigError::new("seed_set_id must not be empty"));
            }
            Some(s) => Some(s.to_owned()),
        };
        let seeds = optional_unique_u64_list(obj, "seeds", "scenario manifest root")?;

        let tie_breaking = match optional_str(obj, "tie_breaking", "scenario manifest root")? {
            None | Some("strict") => TieBreakingMode::Strict,
            Some("chaos") => TieBreakingMode::Chaos,
            Some(other) => {
                return Err(ConfigError::new(format!(
                    "invalid tie_breaking '{other}' (expected 'strict' or 'chaos')"
                )));
            }
        };

        let trace_mode = match optional_str(obj, "trace_mode", "scenario manifest root")? {
            None | Some("fingerprint_only") => TraceMode::FingerprintOnly,
            Some("full") => TraceMode::Full,
            Some(other) => {
                return Err(ConfigError::new(format!(
                    "invalid trace_mode '{other}' (expected 'fingerprint_only' or 'full')"
                )));
            }
        };

        let max_steps = optional_u64(obj, "max_steps", "scenario manifest root")?;
        if max_steps == Some(0) {
            return Err(ConfigError::new("max_steps must be > 0 when specified"));
        }

        let windows_val = require_field(obj, "windows", "scenario manifest root")?;
        let windows = parse_windows(windows_val)?;

        let hosts_val = require_field(obj, "hosts", "scenario manifest root")?;
        let (mut hosts, explicit_reader_initial_cache) = parse_hosts(hosts_val, &windows)?;
        let honest_count = hosts.honest_hosts.len();

        let has_collection = obj.get("collection").is_some_and(|v| !v.is_null());
        let has_dag = obj.get("dag").is_some_and(|v| !v.is_null());
        let dataset = match (has_collection, has_dag) {
            (true, true) => {
                return Err(ConfigError::new(
                    "scenario manifest cannot specify both 'collection' and 'dag' (they are mutually exclusive)",
                ));
            }
            (false, false) => {
                return Err(ConfigError::new(
                    "scenario manifest must specify either 'collection' or 'dag'",
                ));
            }
            (true, false) => DatasetSpec::Collection(parse_collection(
                obj.get("collection").expect("checked present"),
                honest_count,
            )?),
            (false, true) => DatasetSpec::Dag(parse_dag(
                obj.get("dag").expect("checked present"),
                honest_count,
            )?),
        };

        let hostile_peers = match obj.get("hostile_peers") {
            None | Some(JsonValue::Null) => Vec::new(),
            Some(val) => parse_hostile_peers(val, hosts.default_storage_budget_bytes)?,
        };

        let replication = match obj.get("replication") {
            None | Some(JsonValue::Null) => None,
            Some(val) => Some(parse_replication(val, honest_count, &windows)?),
        };

        // Apply optional per-host storage budget overrides from `replication`
        // and default `reader_initial_cache` to `Empty` when Stage 2
        // replication is active (preserving Stage 1's `RootOnly` default when
        // replication is absent).
        if let Some(rep) = &replication {
            for (&host_idx, &budget) in &rep.host_budgets {
                hosts.honest_hosts[host_idx].storage_budget_bytes = budget;
            }
            if rep.enabled && !explicit_reader_initial_cache {
                hosts.reader_initial_cache = ReaderInitialCache::Empty;
            }
        }

        let primary_pub_idx = dataset.publisher_hosts()[0];
        let departures = match obj.get("departures") {
            None | Some(JsonValue::Null) => Vec::new(),
            Some(val) => parse_departures(val, honest_count, primary_pub_idx, &windows)?,
        };

        let sleep_outages = match obj.get("sleep_outages") {
            None | Some(JsonValue::Null) => Vec::new(),
            Some(val) => parse_sleep_outages(val, honest_count, primary_pub_idx, &windows)?,
        };

        let edits = match obj.get("edits") {
            None | Some(JsonValue::Null) => Vec::new(),
            Some(val) => parse_edits(val, honest_count, &dataset, &windows)?,
        };

        if !edits.is_empty() {
            let effective_k_target = replication
                .as_ref()
                .map_or(DEFAULT_REPLICATION_K_TARGET, |r| r.k_target);
            if effective_k_target < 2 {
                return Err(ConfigError::new(format!(
                    "edits require effective replication.k_target >= 2 per ADR 0008 Dimension 4 (got {effective_k_target})"
                )));
            }
        }

        let edition_retirements = match obj.get("edition_retirements") {
            None | Some(JsonValue::Null) => Vec::new(),
            Some(val) => parse_edition_retirements(val, honest_count, &edits, &windows)?,
        };

        let has_stage2 = replication.is_some()
            || !departures.is_empty()
            || !sleep_outages.is_empty()
            || !edits.is_empty()
            || !edition_retirements.is_empty();

        let workload = match obj.get("workload") {
            None | Some(JsonValue::Null) => {
                if !has_stage2 {
                    return Err(ConfigError::new(
                        "scenario manifest root: missing required field 'workload' (optional only when Stage 2 schedules are present)",
                    ));
                }
                None
            }
            Some(val) => Some(parse_workload(val, honest_count, &dataset, &windows)?),
        };

        if let Some(wl) = &workload {
            validate_quiet_edit_windows(wl, &edits, &windows)?;
        }

        Ok(Self {
            name,
            suite,
            description,
            sources,
            seed_set_id,
            seeds,
            tie_breaking,
            trace_mode,
            max_steps,
            windows,
            hosts,
            dataset,
            hostile_peers,
            workload,
            replication,
            departures,
            sleep_outages,
            edits,
            edition_retirements,
        })
    }

    /// Validate that every cohort referenced by honest and hostile hosts
    /// resolves cleanly against `profile`.
    pub fn validate_against_profile(&self, profile: &LinkProfileConfig) -> Result<(), ConfigError> {
        for host in &self.hosts.honest_hosts {
            let _ = profile.resolve_cohort_with_overrides(
                host.cohort.as_deref(),
                host.reachability_override,
                &host.link_overrides,
            )?;
        }
        for group in &self.hostile_peers {
            if group.count > 0 {
                let _ =
                    profile.resolve_cohort(group.cohort.as_deref(), group.reachability_override)?;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Internal JSON field parsing helpers
// ---------------------------------------------------------------------------

fn require_object<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a BTreeMap<String, JsonValue>, ConfigError> {
    val.as_object().ok_or_else(|| {
        ConfigError::new(format!("{ctx}: expected object, found {}", val.type_name()))
    })
}

fn require_array<'a>(val: &'a JsonValue, ctx: &str) -> Result<&'a [JsonValue], ConfigError> {
    val.as_array().ok_or_else(|| {
        ConfigError::new(format!("{ctx}: expected array, found {}", val.type_name()))
    })
}

fn require_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a JsonValue, ConfigError> {
    obj.get(key)
        .ok_or_else(|| ConfigError::new(format!("{ctx}: missing required field '{key}'")))
}

fn reject_unknown_keys(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    allowed: &[&str],
) -> Result<(), ConfigError> {
    for key in obj.keys() {
        if !allowed.iter().any(|a| a == key) {
            return Err(ConfigError::new(format!("{ctx}: unknown field '{key}'")));
        }
    }
    Ok(())
}

fn require_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, ConfigError> {
    let val = require_field(obj, key, ctx)?;
    let s = val.as_str().ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}.{key}: expected string, found {}",
            val.type_name()
        ))
    })?;
    if s.trim().is_empty() {
        return Err(ConfigError::new(format!("{ctx}.{key}: must not be empty")));
    }
    Ok(s)
}

fn optional_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_str().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected string, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<u64, ConfigError> {
    let val = require_field(obj, key, ctx)?;
    val.as_u64().ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}.{key}: expected non-negative integer, found {}",
            val.type_name()
        ))
    })
}

fn optional_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<u64>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_u64().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected non-negative integer, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_usize(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<usize, ConfigError> {
    let v = require_u64(obj, key, ctx)?;
    usize::try_from(v)
        .map_err(|_| ConfigError::new(format!("{ctx}.{key}: value {v} exceeds usize")))
}

fn optional_usize(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<usize>, ConfigError> {
    match optional_u64(obj, key, ctx)? {
        None => Ok(None),
        Some(v) => usize::try_from(v)
            .map(Some)
            .map_err(|_| ConfigError::new(format!("{ctx}.{key}: value {v} exceeds usize"))),
    }
}

fn optional_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_bool().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected boolean, found {}",
                val.type_name()
            ))
        }),
    }
}

fn optional_string_list(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Vec<String>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(Vec::new()),
        Some(val) => {
            let arr = require_array(val, &format!("{ctx}.{key}"))?;
            let mut out = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: expected string, found {}",
                        item.type_name()
                    ))
                })?;
                if s.trim().is_empty() {
                    return Err(ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: must not be empty"
                    )));
                }
                out.push(s.to_owned());
            }
            Ok(out)
        }
    }
}

fn optional_unique_u64_list(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<Vec<u64>>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let arr = require_array(val, &format!("{ctx}.{key}"))?;
            if arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.{key}: must specify at least one seed"
                )));
            }
            let mut out = Vec::with_capacity(arr.len());
            let mut seen = BTreeSet::new();
            for (idx, item) in arr.iter().enumerate() {
                let seed = item.as_u64().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: expected non-negative integer, found {}",
                        item.type_name()
                    ))
                })?;
                if !seen.insert(seed) {
                    return Err(ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: duplicate seed {seed}"
                    )));
                }
                out.push(seed);
            }
            Ok(Some(out))
        }
    }
}

fn parse_optional_duration(
    obj: &BTreeMap<String, JsonValue>,
    ms_key: &str,
    ns_key: &str,
    ctx: &str,
) -> Result<Option<DurationNs>, ConfigError> {
    let ms = optional_u64(obj, ms_key, ctx)?;
    let ns = optional_u64(obj, ns_key, ctx)?;
    match (ms, ns) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either '{ms_key}' or '{ns_key}', not both"
        ))),
        (Some(ms_val), None) => DurationNs::checked_from_millis(ms_val)
            .map(Some)
            .ok_or_else(|| ConfigError::new(format!("{ctx}.{ms_key}: duration overflows u64 ns"))),
        (None, Some(ns_val)) => Ok(Some(DurationNs::from_nanos(ns_val))),
        (None, None) => Ok(None),
    }
}

fn parse_required_duration(
    obj: &BTreeMap<String, JsonValue>,
    ms_key: &str,
    ns_key: &str,
    ctx: &str,
) -> Result<DurationNs, ConfigError> {
    parse_optional_duration(obj, ms_key, ns_key, ctx)?.ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}: missing required duration '{ms_key}' or '{ns_key}'"
        ))
    })
}

fn parse_optional_drop_rate(
    obj: &BTreeMap<String, JsonValue>,
    bps_key: &str,
    ppm_key: &str,
    ctx: &str,
) -> Result<Option<DropRate>, ConfigError> {
    let bps = optional_u64(obj, bps_key, ctx)?;
    let ppm = optional_u64(obj, ppm_key, ctx)?;
    match (bps, ppm) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either '{bps_key}' or '{ppm_key}', not both"
        ))),
        (Some(val), None) => {
            if val > 10_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.{bps_key}: basis points {val} exceeds 10000"
                )));
            }
            Ok(Some(DropRate::from_basis_points(val)))
        }
        (None, Some(val)) => {
            if val > 1_000_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.{ppm_key}: ppm {val} exceeds 1000000"
                )));
            }
            Ok(Some(DropRate::from_ppm(val)))
        }
        (None, None) => Ok(None),
    }
}

fn parse_reachability(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<ReachabilityMode>, ConfigError> {
    match optional_str(obj, "reachability", ctx)? {
        None => Ok(None),
        Some("public_direct") => Ok(Some(ReachabilityMode::PublicDirect)),
        Some("nat_restricted") => Ok(Some(ReachabilityMode::NatRestricted)),
        Some("tor_enabled") => Ok(Some(ReachabilityMode::TorEnabled)),
        Some(other) => Err(ConfigError::new(format!(
            "{ctx}.reachability: invalid value '{other}' (expected 'public_direct', 'nat_restricted', or 'tor_enabled')"
        ))),
    }
}

fn parse_transport_mode(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<ProfileTransportMode, ConfigError> {
    let mode_str = require_non_empty_str(obj, "transport_mode", ctx)?;
    let prefer_tor = optional_bool(obj, "prefer_tor", ctx)?;
    match mode_str {
        "direct" => {
            if prefer_tor.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}.prefer_tor is only valid when transport_mode is 'dual'"
                )));
            }
            Ok(ProfileTransportMode::Direct)
        }
        "tor" => {
            if prefer_tor.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}.prefer_tor is only valid when transport_mode is 'dual'"
                )));
            }
            Ok(ProfileTransportMode::Tor)
        }
        "dual" => Ok(ProfileTransportMode::Dual {
            prefer_tor: prefer_tor.unwrap_or(false),
        }),
        other => Err(ConfigError::new(format!(
            "{ctx}.transport_mode: invalid value '{other}' (expected 'direct', 'tor', or 'dual')"
        ))),
    }
}

fn parse_optional_transport_mode(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<ProfileTransportMode>, ConfigError> {
    if obj.get("transport_mode").is_none_or(JsonValue::is_null) {
        if optional_bool(obj, "prefer_tor", ctx)?.is_some() {
            return Err(ConfigError::new(format!(
                "{ctx}.prefer_tor requires transport_mode = 'dual'"
            )));
        }
        return Ok(None);
    }
    parse_transport_mode(obj, ctx).map(Some)
}

fn parse_tor_circuit(
    val: &JsonValue,
    ctx: &str,
    default_base: TorCircuitProfile,
) -> Result<TorCircuitProfile, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "description",
            "sources",
            "preset",
            "circuit_setup_delay_ms",
            "circuit_setup_delay_ns",
            "circuit_setup_jitter_ms",
            "circuit_setup_jitter_ns",
            "base_rtt_ms",
            "base_rtt_ns",
            "max_jitter_ms",
            "max_jitter_ns",
            "jitter_quantum_ns",
            "per_circuit_bps",
            "idle_expiry_ms",
            "idle_expiry_ns",
            "max_lifetime_ms",
            "max_lifetime_ns",
            "drop_rate_bps",
            "drop_rate_ppm",
            "mid_stream_drop_rate_bps",
            "mid_stream_drop_rate_ppm",
        ],
    )?;
    let _ = optional_str(obj, "description", ctx)?;
    let _ = optional_string_list(obj, "sources", ctx)?;

    let mut circuit = match optional_str(obj, "preset", ctx)? {
        None => default_base,
        Some("standard") => TorCircuitProfile::standard(),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.preset: unknown Tor preset '{other}' (expected 'standard')"
            )));
        }
    };

    if let Some(d) =
        parse_optional_duration(obj, "circuit_setup_delay_ms", "circuit_setup_delay_ns", ctx)?
    {
        circuit = circuit.with_circuit_setup_delay(d);
    }
    if let Some(d) = parse_optional_duration(
        obj,
        "circuit_setup_jitter_ms",
        "circuit_setup_jitter_ns",
        ctx,
    )? {
        circuit = circuit.with_circuit_setup_jitter(d);
    }
    if let Some(d) = parse_optional_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)? {
        circuit = circuit.with_base_rtt(d);
    }
    if let Some(d) = parse_optional_duration(obj, "max_jitter_ms", "max_jitter_ns", ctx)? {
        circuit = circuit.with_max_jitter(d);
    }
    if let Some(q) = optional_u64(obj, "jitter_quantum_ns", ctx)? {
        circuit = circuit.with_jitter_quantum(DurationNs::from_nanos(q));
    }
    if let Some(bps) = optional_u64(obj, "per_circuit_bps", ctx)? {
        circuit = circuit.with_per_circuit_bps(bps);
    }
    if let Some(d) = parse_optional_duration(obj, "idle_expiry_ms", "idle_expiry_ns", ctx)? {
        circuit = circuit.with_idle_expiry(d);
    }

    let has_max_lt_ms = obj.contains_key("max_lifetime_ms");
    let has_max_lt_ns = obj.contains_key("max_lifetime_ns");
    if has_max_lt_ms && has_max_lt_ns {
        return Err(ConfigError::new(format!(
            "{ctx}: specify either 'max_lifetime_ms' or 'max_lifetime_ns', not both"
        )));
    }
    if has_max_lt_ms || has_max_lt_ns {
        let max_lt = parse_optional_duration(obj, "max_lifetime_ms", "max_lifetime_ns", ctx)?;
        circuit = circuit.with_max_lifetime(max_lt);
    }

    if let Some(rate) = parse_optional_drop_rate(obj, "drop_rate_bps", "drop_rate_ppm", ctx)? {
        circuit = circuit.with_drop_rate(rate);
    }
    if let Some(rate) = parse_optional_drop_rate(
        obj,
        "mid_stream_drop_rate_bps",
        "mid_stream_drop_rate_ppm",
        ctx,
    )? {
        circuit = circuit.with_mid_stream_drop_rate(rate);
    }

    Ok(circuit)
}

fn parse_cohort_link_spec(
    val: &JsonValue,
    ctx: &str,
    default_tor: TorCircuitProfile,
) -> Result<CohortLinkSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "description",
            "sources",
            "preset",
            "downlink_bps",
            "uplink_bps",
            "base_rtt_ms",
            "base_rtt_ns",
            "max_jitter_ms",
            "max_jitter_ns",
            "jitter_quantum_ns",
            "drop_rate_bps",
            "drop_rate_ppm",
            "mid_stream_drop_rate_bps",
            "mid_stream_drop_rate_ppm",
            "reachability",
            "transport_mode",
            "prefer_tor",
            "tor_circuit",
        ],
    )?;
    let _ = optional_str(obj, "description", ctx)?;
    let _ = optional_string_list(obj, "sources", ctx)?;

    let mut link = match optional_str(obj, "preset", ctx)? {
        Some("home_broadband") => LinkProfile::home_broadband(),
        Some("institutional_fiber") => LinkProfile::institutional_fiber(),
        Some("mobile_cellular") => LinkProfile::mobile_cellular(),
        Some("ideal") => LinkProfile::ideal(),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.preset: unknown link preset '{other}' (expected 'home_broadband', 'institutional_fiber', 'mobile_cellular', or 'ideal')"
            )));
        }
        None => {
            let downlink = require_u64(obj, "downlink_bps", ctx)?;
            let uplink = require_u64(obj, "uplink_bps", ctx)?;
            let rtt = parse_required_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)?;
            LinkProfile::new(downlink, uplink, rtt)
        }
    };

    if let Some(down) = optional_u64(obj, "downlink_bps", ctx)? {
        link = link.with_downlink_bps(down);
    }
    if let Some(up) = optional_u64(obj, "uplink_bps", ctx)? {
        link = link.with_uplink_bps(up);
    }
    if let Some(rtt) = parse_optional_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)? {
        link = link.with_base_rtt(rtt);
    }
    if let Some(jitter) = parse_optional_duration(obj, "max_jitter_ms", "max_jitter_ns", ctx)? {
        link = link.with_max_jitter(jitter);
    }
    if let Some(q) = optional_u64(obj, "jitter_quantum_ns", ctx)? {
        link = link.with_jitter_quantum(DurationNs::from_nanos(q));
    }
    if let Some(rate) = parse_optional_drop_rate(obj, "drop_rate_bps", "drop_rate_ppm", ctx)? {
        link = link.with_drop_rate(rate);
    }
    if let Some(rate) = parse_optional_drop_rate(
        obj,
        "mid_stream_drop_rate_bps",
        "mid_stream_drop_rate_ppm",
        ctx,
    )? {
        link = link.with_mid_stream_drop_rate(rate);
    }

    let reachability = parse_reachability(obj, ctx)?;
    let transport_mode = parse_optional_transport_mode(obj, ctx)?;
    let tor_circuit = match obj.get("tor_circuit") {
        Some(v) if !v.is_null() => Some(parse_tor_circuit(
            v,
            &format!("{ctx}.tor_circuit"),
            default_tor,
        )?),
        _ => None,
    };

    Ok(CohortLinkSpec {
        link,
        transport_mode,
        tor_circuit,
        reachability,
    })
}

fn parse_windows(val: &JsonValue) -> Result<ScenarioWindows, ConfigError> {
    let ctx = "windows";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "warmup_ms",
            "warmup_ns",
            "measurement_ms",
            "measurement_ns",
            "read_timeout_ms",
            "read_timeout_ns",
        ],
    )?;

    let warmup =
        parse_optional_duration(obj, "warmup_ms", "warmup_ns", ctx)?.unwrap_or(DurationNs::ZERO);
    let measurement = parse_required_duration(obj, "measurement_ms", "measurement_ns", ctx)?;
    if measurement.is_zero() {
        return Err(ConfigError::new("windows.measurement must be > 0"));
    }
    let read_timeout = parse_optional_duration(obj, "read_timeout_ms", "read_timeout_ns", ctx)?
        .unwrap_or_else(|| {
            DurationNs::from_secs(DEFAULT_STAGE2_READ_TIMEOUT_SECS).min(measurement)
        });
    if read_timeout.is_zero() {
        return Err(ConfigError::new(
            "windows.read_timeout (T_read_max) must be > 0",
        ));
    }
    if read_timeout > measurement {
        return Err(ConfigError::new(
            "windows.read_timeout (T_read_max) must be <= windows.measurement",
        ));
    }
    if warmup.checked_add(measurement).is_none() {
        return Err(ConfigError::new(
            "windows.warmup + windows.measurement overflows u64 nanoseconds",
        ));
    }

    Ok(ScenarioWindows {
        warmup,
        measurement,
        read_timeout,
    })
}

fn parse_cache_policy(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<CachePolicy>, ConfigError> {
    match optional_str(obj, "cache_policy", ctx)? {
        None => Ok(None),
        Some("disabled") => Ok(Some(CachePolicy::Disabled)),
        Some("opportunistic") => Ok(Some(CachePolicy::Opportunistic)),
        Some("opportunistic_durable") => Ok(Some(CachePolicy::OpportunisticDurable)),
        Some(other) => Err(ConfigError::new(format!(
            "{ctx}.cache_policy: invalid value '{other}' (expected 'disabled', 'opportunistic', or 'opportunistic_durable')"
        ))),
    }
}

fn parse_hosts(
    val: &JsonValue,
    windows: &ScenarioWindows,
) -> Result<(HostsSpec, bool), ConfigError> {
    let ctx = "hosts";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "count",
            "storage_budget_bytes",
            "cohorts",
            "names",
            "cache_policy",
            "peer_order",
            "hostile_peer_placement",
            "request_timeout_ms",
            "request_timeout_ns",
            "max_retries_per_peer",
            "retry_backoff_base_ms",
            "retry_backoff_base_ns",
            "retry_backoff_max_ms",
            "retry_backoff_max_ns",
            "max_concurrent_outbound",
            "max_concurrent_inbound",
            "reader_initial_cache",
        ],
    )?;

    let count = require_usize(obj, "count", ctx)?;
    if count == 0 {
        return Err(ConfigError::new("hosts.count must be >= 1"));
    }
    let default_budget = require_u64(obj, "storage_budget_bytes", ctx)?;
    let default_cache_policy = parse_cache_policy(obj, ctx)?.unwrap_or(CachePolicy::Disabled);

    let peer_order = match optional_str(obj, "peer_order", ctx)? {
        None | Some("seeded_shuffle") => PeerOrder::SeededShuffle,
        Some("configured") => PeerOrder::Configured,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.peer_order: invalid value '{other}' (expected 'seeded_shuffle' or 'configured')"
            )));
        }
    };

    let hostile_peer_placement = match optional_str(obj, "hostile_peer_placement", ctx)? {
        None | Some("last") => HostilePeerPlacement::Last,
        Some("first") => HostilePeerPlacement::First,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.hostile_peer_placement: invalid value '{other}' (expected 'first' or 'last')"
            )));
        }
    };

    let request_timeout =
        parse_optional_duration(obj, "request_timeout_ms", "request_timeout_ns", ctx)?
            .unwrap_or_else(|| DEFAULT_CALL_TIMEOUT.min(windows.read_timeout));
    if request_timeout.is_zero() {
        return Err(ConfigError::new("hosts.request_timeout must be > 0"));
    }

    let max_retries_per_peer = match optional_u64(obj, "max_retries_per_peer", ctx)? {
        None => DEFAULT_MAX_RETRIES_PER_PEER,
        Some(v) => u32::try_from(v)
            .map_err(|_| ConfigError::new("hosts.max_retries_per_peer exceeds u32"))?,
    };

    let retry_backoff_base =
        parse_optional_duration(obj, "retry_backoff_base_ms", "retry_backoff_base_ns", ctx)?
            .unwrap_or(DEFAULT_RETRY_BACKOFF_BASE);
    let retry_backoff_max =
        parse_optional_duration(obj, "retry_backoff_max_ms", "retry_backoff_max_ns", ctx)?
            .unwrap_or_else(|| DEFAULT_RETRY_BACKOFF_MAX.max(retry_backoff_base));

    let default_max_out = optional_usize(obj, "max_concurrent_outbound", ctx)?;
    if default_max_out == Some(0) {
        return Err(ConfigError::new(
            "hosts.max_concurrent_outbound must be > 0 when specified",
        ));
    }
    let default_max_in = optional_usize(obj, "max_concurrent_inbound", ctx)?;
    if default_max_in == Some(0) {
        return Err(ConfigError::new(
            "hosts.max_concurrent_inbound must be > 0 when specified",
        ));
    }

    let (reader_initial_cache, explicit_reader_initial_cache) = match optional_str(
        obj,
        "reader_initial_cache",
        ctx,
    )? {
        None => (ReaderInitialCache::RootOnly, false),
        Some("root_only") => (ReaderInitialCache::RootOnly, true),
        Some("empty") => (ReaderInitialCache::Empty, true),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.reader_initial_cache: invalid value '{other}' (expected 'root_only' or 'empty')"
            )));
        }
    };

    let top_names = match obj.get("names") {
        None | Some(JsonValue::Null) => Vec::new(),
        Some(v) => {
            let arr = require_array(v, "hosts.names")?;
            if arr.len() > count {
                return Err(ConfigError::new(format!(
                    "hosts.names has {} entries, exceeding hosts.count ({count})",
                    arr.len()
                )));
            }
            let mut names = Vec::with_capacity(arr.len());
            for (i, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ConfigError::new(format!("hosts.names[{i}]: expected string"))
                })?;
                if s.trim().is_empty() {
                    return Err(ConfigError::new(format!(
                        "hosts.names[{i}]: must not be empty"
                    )));
                }
                names.push(s.to_owned());
            }
            names
        }
    };

    let mut honest_hosts = Vec::with_capacity(count);
    if let Some(cohorts_val) = obj.get("cohorts")
        && !cohorts_val.is_null()
    {
        let arr = require_array(cohorts_val, "hosts.cohorts")?;
        let mut next_index = 0usize;
        for (group_idx, item) in arr.iter().enumerate() {
            let gctx = format!("hosts.cohorts[{group_idx}]");
            let gobj = require_object(item, &gctx)?;
            reject_unknown_keys(
                gobj,
                &gctx,
                &[
                    "cohort",
                    "count",
                    "storage_budget_bytes",
                    "reachability",
                    "cache_policy",
                    "max_concurrent_outbound",
                    "max_concurrent_inbound",
                    "names",
                    "max_jitter_ms",
                    "max_jitter_ns",
                    "drop_rate_bps",
                    "drop_rate_ppm",
                    "mid_stream_drop_rate_bps",
                    "mid_stream_drop_rate_ppm",
                ],
            )?;
            let cohort_name = require_non_empty_str(gobj, "cohort", &gctx)?.to_owned();
            let gcount = require_usize(gobj, "count", &gctx)?;
            let budget =
                optional_u64(gobj, "storage_budget_bytes", &gctx)?.unwrap_or(default_budget);
            let reach = parse_reachability(gobj, &gctx)?;
            let link_overrides = CohortLinkOverrides {
                max_jitter: parse_optional_duration(gobj, "max_jitter_ms", "max_jitter_ns", &gctx)?,
                drop_rate: parse_optional_drop_rate(gobj, "drop_rate_bps", "drop_rate_ppm", &gctx)?,
                mid_stream_drop_rate: parse_optional_drop_rate(
                    gobj,
                    "mid_stream_drop_rate_bps",
                    "mid_stream_drop_rate_ppm",
                    &gctx,
                )?,
            };
            let cache = parse_cache_policy(gobj, &gctx)?.unwrap_or(default_cache_policy);
            let max_out =
                optional_usize(gobj, "max_concurrent_outbound", &gctx)?.or(default_max_out);
            let max_in = optional_usize(gobj, "max_concurrent_inbound", &gctx)?.or(default_max_in);
            if max_out == Some(0) || max_in == Some(0) {
                return Err(ConfigError::new(format!(
                    "{gctx}: concurrency caps must be > 0 when specified"
                )));
            }
            let gnames = match gobj.get("names") {
                None | Some(JsonValue::Null) => Vec::new(),
                Some(nv) => {
                    let narr = require_array(nv, &format!("{gctx}.names"))?;
                    if narr.len() > gcount {
                        return Err(ConfigError::new(format!(
                            "{gctx}.names has {} entries, exceeding cohort count {gcount}",
                            narr.len()
                        )));
                    }
                    narr.iter()
                        .enumerate()
                        .map(|(i, x)| {
                            x.as_str()
                                .filter(|s| !s.trim().is_empty())
                                .map(str::to_owned)
                                .ok_or_else(|| {
                                    ConfigError::new(format!(
                                        "{gctx}.names[{i}]: expected non-empty string"
                                    ))
                                })
                        })
                        .collect::<Result<Vec<_>, _>>()?
                }
            };

            for local_i in 0..gcount {
                let idx = next_index;
                next_index += 1;
                let explicit_name = gnames
                    .get(local_i)
                    .cloned()
                    .or_else(|| top_names.get(idx).cloned());
                honest_hosts.push(HonestHostSpec {
                    index: idx,
                    name: explicit_name,
                    cohort: Some(cohort_name.clone()),
                    storage_budget_bytes: budget,
                    reachability_override: reach,
                    link_overrides,
                    cache_policy: cache,
                    max_concurrent_outbound: max_out,
                    max_concurrent_inbound: max_in,
                });
            }
        }
        if honest_hosts.len() != count {
            return Err(ConfigError::new(format!(
                "hosts.cohorts sum ({}) does not match hosts.count ({count})",
                honest_hosts.len()
            )));
        }
    } else {
        for idx in 0..count {
            honest_hosts.push(HonestHostSpec {
                index: idx,
                name: top_names.get(idx).cloned(),
                cohort: None,
                storage_budget_bytes: default_budget,
                reachability_override: None,
                link_overrides: CohortLinkOverrides::default(),
                cache_policy: default_cache_policy,
                max_concurrent_outbound: default_max_out,
                max_concurrent_inbound: default_max_in,
            });
        }
    }

    Ok((
        HostsSpec {
            honest_hosts,
            default_storage_budget_bytes: default_budget,
            peer_order,
            hostile_peer_placement,
            request_timeout,
            max_retries_per_peer,
            retry_backoff_base,
            retry_backoff_max,
            reader_initial_cache,
        },
        explicit_reader_initial_cache,
    ))
}

fn parse_collection(val: &JsonValue, honest_count: usize) -> Result<CollectionSpec, ConfigError> {
    let ctx = "collection";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "books",
            "publish_mode",
            "page_compression",
            "pin_published_roots",
            "publisher_hosts",
            "initial_replica_hosts",
        ],
    )?;

    let books_arr = require_array(require_field(obj, "books", ctx)?, "collection.books")?;
    if books_arr.is_empty() {
        return Err(ConfigError::new(
            "collection.books must contain at least one book",
        ));
    }

    let mut books = Vec::with_capacity(books_arr.len());
    let mut seen_titles = BTreeSet::new();
    for (i, bval) in books_arr.iter().enumerate() {
        let bctx = format!("collection.books[{i}]");
        let bobj = require_object(bval, &bctx)?;
        reject_unknown_keys(bobj, &bctx, &["title", "page_count", "page_bytes", "pages"])?;
        let title = require_non_empty_str(bobj, "title", &bctx)?.to_owned();
        if !seen_titles.insert(title.clone()) {
            return Err(ConfigError::new(format!(
                "{bctx}: duplicate book title '{title}'"
            )));
        }
        let page_count = optional_u64(bobj, "page_count", &bctx)?.unwrap_or(0);
        if page_count > MAX_PAGES_PER_BOOK {
            return Err(ConfigError::new(format!(
                "{bctx}.page_count ({page_count}) exceeds maximum {MAX_PAGES_PER_BOOK}"
            )));
        }
        let page_bytes = optional_usize(bobj, "page_bytes", &bctx)?.unwrap_or(DEFAULT_PAGE_BYTES);
        if page_count > 0 && page_bytes == 0 {
            return Err(ConfigError::new(format!(
                "{bctx}.page_bytes must be > 0 when page_count > 0"
            )));
        }

        let mut explicit_pages = BTreeMap::new();
        if let Some(pval) = bobj.get("pages")
            && !pval.is_null()
        {
            let pobj = require_object(pval, &format!("{bctx}.pages"))?;
            for (k, v) in pobj {
                let page_num = k.parse::<u64>().map_err(|_| {
                    ConfigError::new(format!("{bctx}.pages: invalid u64 page number '{k}'"))
                })?;
                let text = v.as_str().ok_or_else(|| {
                    ConfigError::new(format!("{bctx}.pages.{k}: expected UTF-8 string"))
                })?;
                explicit_pages.insert(page_num, text.to_owned());
            }
        }

        if page_count == 0 && explicit_pages.is_empty() {
            return Err(ConfigError::new(format!(
                "{bctx}: book '{title}' must define at least one page via 'page_count' or 'pages'"
            )));
        }

        books.push(BookSpec {
            title,
            page_count,
            page_bytes,
            explicit_pages,
        });
    }

    let publish_mode = match optional_str(obj, "publish_mode", ctx)? {
        None | Some("public") => FixturePublishMode::Public,
        Some("keyed") => FixturePublishMode::Keyed,
        Some("keyed_envelope") => FixturePublishMode::KeyedEnvelope,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "collection.publish_mode: invalid value '{other}' (expected 'public', 'keyed', or 'keyed_envelope')"
            )));
        }
    };

    let page_compression = match optional_str(obj, "page_compression", ctx)? {
        None | Some("none") => CompressionCodec::NONE,
        Some("draft_v1") => CompressionCodec::DRAFT_V1,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "collection.page_compression: invalid value '{other}' (expected 'none' or 'draft_v1')"
            )));
        }
    };

    let pin_published_roots = optional_bool(obj, "pin_published_roots", ctx)?.unwrap_or(true);

    let publisher_hosts = match obj.get("publisher_hosts") {
        None | Some(JsonValue::Null) => vec![0],
        Some(v) => {
            let list = parse_host_index_list(v, "collection.publisher_hosts", honest_count)?;
            if list.is_empty() {
                return Err(ConfigError::new(
                    "collection.publisher_hosts must specify at least one honest host",
                ));
            }
            list
        }
    };

    let initial_replica_hosts = match obj.get("initial_replica_hosts") {
        None | Some(JsonValue::Null) => Vec::new(),
        Some(v) => parse_host_index_list(v, "collection.initial_replica_hosts", honest_count)?,
    };

    Ok(CollectionSpec {
        books,
        publish_mode,
        page_compression,
        pin_published_roots,
        publisher_hosts,
        initial_replica_hosts,
    })
}

fn parse_host_index_list(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
) -> Result<Vec<usize>, ConfigError> {
    let arr = require_array(val, ctx)?;
    let mut out = Vec::with_capacity(arr.len());
    let mut seen = BTreeSet::new();
    for (i, item) in arr.iter().enumerate() {
        let idx = item.as_usize().ok_or_else(|| {
            ConfigError::new(format!("{ctx}[{i}]: expected non-negative host index"))
        })?;
        if idx >= honest_count {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: host index {idx} out of range (honest hosts: 0..{honest_count})"
            )));
        }
        if !seen.insert(idx) {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: duplicate host index {idx}"
            )));
        }
        out.push(idx);
    }
    Ok(out)
}

fn parse_hostile_peers(
    val: &JsonValue,
    default_budget: u64,
) -> Result<Vec<HostilePeerGroupSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_hostile_group(
            val,
            "hostile_peers",
            default_budget,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_hostile_group(item, &format!("hostile_peers[{i}]"), default_budget)
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "hostile_peers: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_hostile_group(
    val: &JsonValue,
    ctx: &str,
    default_budget: u64,
) -> Result<HostilePeerGroupSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "count",
            "behavior",
            "cohort",
            "reachability",
            "storage_budget_bytes",
            "include_in_honest_known_peers",
            "byte_offset",
            "xor_mask",
            "seed_objects",
            "tampered_text",
            "initial_delay_ms",
            "initial_delay_ns",
            "per_chunk_delay_ms",
            "per_chunk_delay_ns",
            "chunk_bytes",
            "total_chunks",
            "oversized_extra_bytes",
        ],
    )?;

    let count = require_usize(obj, "count", ctx)?;
    let behavior_name = match optional_str(obj, "behavior", ctx)? {
        Some(b) => b,
        None if count == 0 => "silent_drop",
        None => {
            return Err(ConfigError::new(format!(
                "{ctx}: missing required field 'behavior'"
            )));
        }
    };

    let behavior = match behavior_name {
        "corrupt_bytes" => {
            let byte_offset = optional_usize(obj, "byte_offset", ctx)?.unwrap_or(0);
            let xor_mask_u64 = optional_u64(obj, "xor_mask", ctx)?.unwrap_or(1);
            let xor_mask = u8::try_from(xor_mask_u64).map_err(|_| {
                ConfigError::new(format!("{ctx}.xor_mask: {xor_mask_u64} exceeds u8"))
            })?;
            let seed_objects = optional_bool(obj, "seed_objects", ctx)?.unwrap_or(true);
            HostileBehavior::CorruptBytes {
                byte_offset,
                xor_mask,
                seed_objects,
            }
        }
        "return_tampered" => {
            let text = optional_str(obj, "tampered_text", ctx)?
                .unwrap_or("collective-hostile-tampered-object-bytes");
            if text.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.tampered_text: must not be empty"
                )));
            }
            HostileBehavior::ReturnTampered {
                payload: text.as_bytes().to_vec(),
            }
        }
        "silent_drop" => HostileBehavior::SilentDrop,
        "tarpit" => {
            let initial_delay =
                parse_optional_duration(obj, "initial_delay_ms", "initial_delay_ns", ctx)?
                    .unwrap_or_else(|| DurationNs::from_millis(200));
            let per_chunk_delay =
                parse_optional_duration(obj, "per_chunk_delay_ms", "per_chunk_delay_ns", ctx)?
                    .unwrap_or_else(|| DurationNs::from_secs(1));
            let chunk_bytes = optional_usize(obj, "chunk_bytes", ctx)?.unwrap_or(1).max(1);
            let total_chunks = optional_usize(obj, "total_chunks", ctx)?.unwrap_or(0);
            HostileBehavior::Tarpit {
                initial_delay,
                per_chunk_delay,
                chunk_bytes,
                total_chunks,
            }
        }
        "malformed_response" => HostileBehavior::MalformedResponse,
        "oversized_response" => {
            let extra_bytes = optional_usize(obj, "oversized_extra_bytes", ctx)?.unwrap_or(64);
            HostileBehavior::OversizedResponse { extra_bytes }
        }
        "unreachable" => HostileBehavior::Fail(TransportError::Unreachable),
        "overloaded" => HostileBehavior::Fail(TransportError::Overloaded),
        "rejected" => HostileBehavior::Fail(TransportError::Rejected),
        "not_found" => HostileBehavior::Fail(TransportError::NotFound),
        other => {
            return Err(ConfigError::new(format!(
                "{ctx}.behavior: unsupported behavior '{other}'"
            )));
        }
    };

    let cohort = optional_str(obj, "cohort", ctx)?.map(str::to_owned);
    let reachability_override = parse_reachability(obj, ctx)?;
    let storage_budget_bytes =
        optional_u64(obj, "storage_budget_bytes", ctx)?.unwrap_or(default_budget);
    let include_in_honest_known_peers =
        optional_bool(obj, "include_in_honest_known_peers", ctx)?.unwrap_or(true);

    Ok(HostilePeerGroupSpec {
        count,
        behavior,
        cohort,
        reachability_override,
        storage_budget_bytes,
        include_in_honest_known_peers,
    })
}

fn default_reader_hosts(honest_count: usize, dataset: &DatasetSpec) -> Vec<usize> {
    let holders = dataset.initial_holder_hosts();
    let non_holders: Vec<usize> = (0..honest_count).filter(|i| !holders.contains(i)).collect();
    if non_holders.is_empty() {
        (0..honest_count).collect()
    } else {
        non_holders
    }
}

fn parse_workload(
    val: &JsonValue,
    honest_count: usize,
    dataset: &DatasetSpec,
    windows: &ScenarioWindows,
) -> Result<WorkloadSpec, ConfigError> {
    let ctx = "workload";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(obj, ctx, &["requests", "periodic", "random"])?;

    let book_map: BTreeMap<&str, &BookSpec> = match dataset {
        DatasetSpec::Collection(c) => c.books.iter().map(|b| (b.title.as_str(), b)).collect(),
        DatasetSpec::Dag(_) => BTreeMap::new(),
    };
    let t_end = windows.t_end_ns();

    let mut requests = Vec::new();
    if let Some(rval) = obj.get("requests")
        && !rval.is_null()
    {
        let arr = require_array(rval, "workload.requests")?;
        for (i, item) in arr.iter().enumerate() {
            let rctx = format!("workload.requests[{i}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(
                robj,
                &rctx,
                &[
                    "at_ms",
                    "at_ns",
                    "reader_host",
                    "book",
                    "page",
                    "leaf_index",
                ],
            )?;
            let at = parse_required_duration(robj, "at_ms", "at_ns", &rctx)?;
            if at.as_nanos() > t_end {
                return Err(ConfigError::new(format!(
                    "{rctx}: scheduled time {}ns exceeds window end {t_end}ns",
                    at.as_nanos()
                )));
            }
            let reader_host = require_usize(robj, "reader_host", &rctx)?;
            if reader_host >= honest_count {
                return Err(ConfigError::new(format!(
                    "{rctx}.reader_host: {reader_host} out of range (honest hosts: 0..{honest_count})"
                )));
            }
            let target = match dataset {
                DatasetSpec::Collection(_) => {
                    if robj.get("leaf_index").is_some_and(|v| !v.is_null()) {
                        return Err(ConfigError::new(format!(
                            "{rctx}.leaf_index is only valid for 'dag' scenarios"
                        )));
                    }
                    let book = require_non_empty_str(robj, "book", &rctx)?;
                    let Some(book_spec) = book_map.get(book) else {
                        return Err(ConfigError::new(format!(
                            "{rctx}.book: unknown book '{book}'"
                        )));
                    };
                    let page = require_u64(robj, "page", &rctx)?;
                    if !book_spec.has_page(page) {
                        return Err(ConfigError::new(format!(
                            "{rctx}.page: page {page} does not exist in book '{book}'"
                        )));
                    }
                    ReadTarget::BookPage {
                        book: book.to_owned(),
                        page,
                    }
                }
                DatasetSpec::Dag(dag) => {
                    if robj.get("book").is_some_and(|v| !v.is_null())
                        || robj.get("page").is_some_and(|v| !v.is_null())
                    {
                        return Err(ConfigError::new(format!(
                            "{rctx}: 'book'/'page' fields are only valid for 'collection' scenarios; use 'leaf_index' for 'dag'"
                        )));
                    }
                    let leaf_index = require_usize(robj, "leaf_index", &rctx)?;
                    if leaf_index >= dag.leaf_count {
                        return Err(ConfigError::new(format!(
                            "{rctx}.leaf_index: {leaf_index} out of range (dag leaf_count: {})",
                            dag.leaf_count
                        )));
                    }
                    ReadTarget::DagLeaf { leaf_index }
                }
            };
            requests.push(ExplicitReadRequest {
                at_ns: at.as_nanos(),
                reader_host,
                target,
            });
        }
    }

    let periodic = match obj.get("periodic") {
        None | Some(JsonValue::Null) => None,
        Some(pval) => {
            let pctx = "workload.periodic";
            let pobj = require_object(pval, pctx)?;
            reject_unknown_keys(
                pobj,
                pctx,
                &[
                    "reader_hosts",
                    "interval_ms",
                    "interval_ns",
                    "start_ms",
                    "start_ns",
                    "end_ms",
                    "end_ns",
                    "max_reads",
                    "target_selection",
                ],
            )?;
            let reader_hosts = match pobj.get("reader_hosts") {
                None | Some(JsonValue::Null) => default_reader_hosts(honest_count, dataset),
                Some(rv) => {
                    let list =
                        parse_host_index_list(rv, "workload.periodic.reader_hosts", honest_count)?;
                    if list.is_empty() {
                        return Err(ConfigError::new(
                            "workload.periodic.reader_hosts must not be empty",
                        ));
                    }
                    list
                }
            };
            let interval = parse_required_duration(pobj, "interval_ms", "interval_ns", pctx)?;
            if interval.is_zero() {
                return Err(ConfigError::new("workload.periodic.interval must be > 0"));
            }
            let start = parse_optional_duration(pobj, "start_ms", "start_ns", pctx)?
                .unwrap_or(windows.warmup);
            let end = parse_optional_duration(pobj, "end_ms", "end_ns", pctx)?
                .unwrap_or(DurationNs::from_nanos(t_end));
            if end < start {
                return Err(ConfigError::new("workload.periodic: end must be >= start"));
            }
            if end.as_nanos() > t_end {
                return Err(ConfigError::new(
                    "workload.periodic: end exceeds scenario window end",
                ));
            }
            let max_reads = optional_u64(pobj, "max_reads", pctx)?;
            let span_ns = u128::from(end.as_nanos() - start.as_nanos());
            let unbounded_count = span_ns / u128::from(interval.as_nanos()) + 1;
            let effective_count =
                max_reads.map_or(unbounded_count, |m| unbounded_count.min(u128::from(m)));
            if effective_count > u128::from(MAX_GENERATED_READS) {
                return Err(ConfigError::new(format!(
                    "workload.periodic would generate {effective_count} reads (max {MAX_GENERATED_READS})"
                )));
            }
            let target_selection = match optional_str(pobj, "target_selection", pctx)? {
                None | Some("round_robin") => TargetSelection::RoundRobin,
                Some("seeded_random") => TargetSelection::SeededRandom,
                Some(other) => {
                    return Err(ConfigError::new(format!(
                        "workload.periodic.target_selection: invalid value '{other}'"
                    )));
                }
            };
            Some(PeriodicWorkloadSpec {
                reader_hosts,
                interval_ns: interval.as_nanos(),
                start_ns: start.as_nanos(),
                end_ns: end.as_nanos(),
                max_reads,
                target_selection,
            })
        }
    };

    let random = match obj.get("random") {
        None | Some(JsonValue::Null) => None,
        Some(rval) => {
            let rctx = "workload.random";
            let robj = require_object(rval, rctx)?;
            reject_unknown_keys(
                robj,
                rctx,
                &[
                    "reader_hosts",
                    "count",
                    "start_ms",
                    "start_ns",
                    "end_ms",
                    "end_ns",
                ],
            )?;
            let reader_hosts = match robj.get("reader_hosts") {
                None | Some(JsonValue::Null) => default_reader_hosts(honest_count, dataset),
                Some(rv) => {
                    let list =
                        parse_host_index_list(rv, "workload.random.reader_hosts", honest_count)?;
                    if list.is_empty() {
                        return Err(ConfigError::new(
                            "workload.random.reader_hosts must not be empty",
                        ));
                    }
                    list
                }
            };
            let count = require_u64(robj, "count", rctx)?;
            if count > MAX_GENERATED_READS {
                return Err(ConfigError::new(format!(
                    "workload.random.count ({count}) exceeds maximum {MAX_GENERATED_READS}"
                )));
            }
            let start = parse_optional_duration(robj, "start_ms", "start_ns", rctx)?
                .unwrap_or(windows.warmup);
            let end = parse_optional_duration(robj, "end_ms", "end_ns", rctx)?
                .unwrap_or(DurationNs::from_nanos(t_end));
            if end < start {
                return Err(ConfigError::new("workload.random: end must be >= start"));
            }
            if end.as_nanos() > t_end {
                return Err(ConfigError::new(
                    "workload.random: end exceeds scenario window end",
                ));
            }
            Some(RandomWorkloadSpec {
                reader_hosts,
                count,
                start_ns: start.as_nanos(),
                end_ns: end.as_nanos(),
            })
        }
    };

    if requests.is_empty() && periodic.is_none() && random.is_none() {
        return Err(ConfigError::new(
            "workload must specify at least one of 'requests', 'periodic', or 'random'",
        ));
    }

    Ok(WorkloadSpec {
        requests,
        periodic,
        random,
    })
}

fn optional_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<f64>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => match val.as_f64() {
            Some(v) if v.is_finite() => Ok(Some(v)),
            Some(_) => Err(ConfigError::new(format!(
                "{ctx}.{key}: expected finite number"
            ))),
            None => Err(ConfigError::new(format!(
                "{ctx}.{key}: expected number, found {}",
                val.type_name()
            ))),
        },
    }
}

fn parse_publish_mode_str(val: &str, ctx: &str) -> Result<FixturePublishMode, ConfigError> {
    match val {
        "public" => Ok(FixturePublishMode::Public),
        "keyed" => Ok(FixturePublishMode::Keyed),
        "keyed_envelope" => Ok(FixturePublishMode::KeyedEnvelope),
        other => Err(ConfigError::new(format!(
            "{ctx}: invalid value '{other}' (expected 'public', 'keyed', or 'keyed_envelope')"
        ))),
    }
}

fn parse_dag(val: &JsonValue, honest_count: usize) -> Result<DagSpec, ConfigError> {
    let ctx = "dag";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "depth",
            "fan_out",
            "leaf_count",
            "leaf_bytes",
            "min_leaf_bytes",
            "max_leaf_bytes",
            "publish_mode",
            "encryption_mode",
            "leaf_compression",
            "pin_published_roots",
            "publisher_hosts",
            "initial_replica_hosts",
            "sharing",
        ],
    )?;

    let depth = require_usize(obj, "depth", ctx)?;
    if depth > MAX_DAG_DEPTH {
        return Err(ConfigError::new(format!(
            "dag.depth ({depth}) exceeds maximum {MAX_DAG_DEPTH}"
        )));
    }

    let max_links = ObjectBounds::DRAFT_DEFAULT.max_links;
    let fan_out = if depth == 0 {
        let f = optional_usize(obj, "fan_out", ctx)?.unwrap_or(1);
        if f != 1 {
            return Err(ConfigError::new(
                "dag.fan_out must be 1 (or omitted) when dag.depth == 0",
            ));
        }
        1
    } else {
        let f = require_usize(obj, "fan_out", ctx)?;
        if f == 0 {
            return Err(ConfigError::new(
                "dag.fan_out must be >= 1 when dag.depth >= 1",
            ));
        }
        if f > max_links {
            return Err(ConfigError::new(format!(
                "dag.fan_out ({f}) exceeds normative max_links ({max_links})"
            )));
        }
        f
    };

    let max_leaves_for_shape: u128 = if depth == 0 {
        1
    } else {
        let mut prod: u128 = 1;
        for _ in 0..depth {
            prod = prod.saturating_mul(fan_out as u128);
            if prod > MAX_DAG_LEAVES as u128 {
                break;
            }
        }
        prod
    };

    let leaf_count = match optional_usize(obj, "leaf_count", ctx)? {
        Some(explicit) => {
            if explicit == 0 {
                return Err(ConfigError::new("dag.leaf_count must be >= 1"));
            }
            if explicit > MAX_DAG_LEAVES {
                return Err(ConfigError::new(format!(
                    "dag.leaf_count ({explicit}) exceeds maximum {MAX_DAG_LEAVES}"
                )));
            }
            if (explicit as u128) > max_leaves_for_shape {
                return Err(ConfigError::new(format!(
                    "dag.leaf_count ({explicit}) exceeds fan_out^depth ({max_leaves_for_shape})"
                )));
            }
            explicit
        }
        None => {
            if max_leaves_for_shape > MAX_DAG_LEAVES as u128 {
                return Err(ConfigError::new(format!(
                    "dag fan_out^depth ({fan_out}^{depth}) exceeds maximum {MAX_DAG_LEAVES} leaves; specify an explicit 'leaf_count' or smaller depth/fan_out"
                )));
            }
            max_leaves_for_shape as usize
        }
    };

    let fixed_leaf = optional_usize(obj, "leaf_bytes", ctx)?;
    let min_leaf = optional_usize(obj, "min_leaf_bytes", ctx)?;
    let max_leaf = optional_usize(obj, "max_leaf_bytes", ctx)?;
    let (min_leaf_bytes, max_leaf_bytes) = match (fixed_leaf, min_leaf, max_leaf) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
            return Err(ConfigError::new(
                "dag: specify either 'leaf_bytes' or 'min_leaf_bytes'/'max_leaf_bytes', not both",
            ));
        }
        (Some(bytes), None, None) => (bytes, bytes),
        (None, Some(min_b), Some(max_b)) => (min_b, max_b),
        (None, Some(_), None) | (None, None, Some(_)) => {
            return Err(ConfigError::new(
                "dag: 'min_leaf_bytes' and 'max_leaf_bytes' must be specified together",
            ));
        }
        (None, None, None) => (DEFAULT_DAG_LEAF_BYTES, DEFAULT_DAG_LEAF_BYTES),
    };
    if min_leaf_bytes == 0 {
        return Err(ConfigError::new("dag leaf byte size must be >= 1"));
    }
    if max_leaf_bytes < min_leaf_bytes {
        return Err(ConfigError::new(format!(
            "dag.max_leaf_bytes ({max_leaf_bytes}) must be >= dag.min_leaf_bytes ({min_leaf_bytes})"
        )));
    }
    if max_leaf_bytes > MAX_DAG_LEAF_BYTES {
        return Err(ConfigError::new(format!(
            "dag leaf byte size ({max_leaf_bytes}) exceeds maximum {MAX_DAG_LEAF_BYTES}"
        )));
    }

    let publish_mode_str = optional_str(obj, "publish_mode", ctx)?;
    let encryption_mode_str = optional_str(obj, "encryption_mode", ctx)?;
    let publish_mode = match (publish_mode_str, encryption_mode_str) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::new(
                "dag: specify either 'publish_mode' or 'encryption_mode', not both",
            ));
        }
        (Some(s), None) => parse_publish_mode_str(s, "dag.publish_mode")?,
        (None, Some(s)) => parse_publish_mode_str(s, "dag.encryption_mode")?,
        (None, None) => FixturePublishMode::Public,
    };

    let leaf_compression = match optional_str(obj, "leaf_compression", ctx)? {
        None | Some("none") => CompressionCodec::NONE,
        Some("draft_v1") => CompressionCodec::DRAFT_V1,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "dag.leaf_compression: invalid value '{other}' (expected 'none' or 'draft_v1')"
            )));
        }
    };

    let pin_published_roots = optional_bool(obj, "pin_published_roots", ctx)?.unwrap_or(true);

    let publisher_hosts = match obj.get("publisher_hosts") {
        None | Some(JsonValue::Null) => vec![0],
        Some(v) => {
            let list = parse_host_index_list(v, "dag.publisher_hosts", honest_count)?;
            if list.is_empty() {
                return Err(ConfigError::new(
                    "dag.publisher_hosts must specify at least one honest host",
                ));
            }
            list
        }
    };

    let initial_replica_hosts = match obj.get("initial_replica_hosts") {
        None | Some(JsonValue::Null) => Vec::new(),
        Some(v) => parse_host_index_list(v, "dag.initial_replica_hosts", honest_count)?,
    };

    let sharing = match obj.get("sharing") {
        None | Some(JsonValue::Null) => None,
        Some(v) => Some(parse_dag_sharing(
            v,
            depth,
            fan_out,
            leaf_count,
            min_leaf_bytes,
            max_leaf_bytes,
            publish_mode,
        )?),
    };

    Ok(DagSpec {
        depth,
        fan_out,
        leaf_count,
        min_leaf_bytes,
        max_leaf_bytes,
        publish_mode,
        leaf_compression,
        pin_published_roots,
        publisher_hosts,
        initial_replica_hosts,
        sharing,
    })
}

fn prefix_leaf_range(
    prefix: &[usize],
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
) -> (usize, usize) {
    let mut start: u128 = 0;
    for &digit in prefix {
        start = start
            .saturating_mul(fan_out as u128)
            .saturating_add(digit as u128);
    }
    let mut span: u128 = 1;
    for _ in prefix.len()..depth {
        start = start.saturating_mul(fan_out as u128);
        span = span.saturating_mul(fan_out as u128);
    }
    let end = start.saturating_add(span).min(leaf_count as u128);
    if start >= end {
        (0, 0)
    } else {
        (start as usize, end as usize)
    }
}

fn full_subtree_leaf_span(depth: usize, level: usize, fan_out: usize) -> Option<usize> {
    let mut span: u128 = 1;
    for _ in level..depth {
        span = span.checked_mul(fan_out as u128)?;
        if span > MAX_DAG_LEAVES as u128 {
            return None;
        }
    }
    usize::try_from(span).ok()
}

fn prefix_is_ancestor(ancestor: &[usize], descendant: &[usize]) -> bool {
    ancestor.len() <= descendant.len() && descendant[..ancestor.len()] == *ancestor
}

fn ranges_overlap(a: (usize, usize), b: (usize, usize)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

fn parse_dag_prefix(
    val: &JsonValue,
    ctx: &str,
    depth: usize,
    fan_out: usize,
) -> Result<Vec<usize>, ConfigError> {
    let arr = require_array(val, ctx)?;
    if arr.len() < 2 || arr.len() >= depth {
        return Err(ConfigError::new(format!(
            "{ctx}: subtree prefix length {} must satisfy 2 <= len < dag.depth ({depth}) so shared interior subtrees span distinct parent branches",
            arr.len()
        )));
    }
    let mut out = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        let d = item.as_usize().ok_or_else(|| {
            ConfigError::new(format!("{ctx}[{i}]: expected non-negative branch digit"))
        })?;
        if d >= fan_out {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: branch digit {d} >= dag.fan_out ({fan_out})"
            )));
        }
        out.push(d);
    }
    Ok(out)
}

fn parse_dag_sharing(
    val: &JsonValue,
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
    min_leaf_bytes: usize,
    max_leaf_bytes: usize,
    publish_mode: FixturePublishMode,
) -> Result<DagSharingSpec, ConfigError> {
    let ctx = "dag.sharing";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "shared_leaves",
            "shared_subtrees",
            "leaf_share_bps",
            "subtree_share_bps",
            "subtree_depth",
            "max_fan_in",
        ],
    )?;

    if depth < 2 {
        return Err(ConfigError::new(format!(
            "{ctx}: cross-branch DAG sharing requires dag.depth >= 2 (got {depth})"
        )));
    }

    let max_fan_in = optional_usize(obj, "max_fan_in", ctx)?.unwrap_or(DEFAULT_MAX_SHARING_FAN_IN);
    if !(2..=MAX_SHARING_FAN_IN).contains(&max_fan_in) {
        return Err(ConfigError::new(format!(
            "{ctx}.max_fan_in ({max_fan_in}) must be in 2..={MAX_SHARING_FAN_IN}"
        )));
    }

    // 1. Parse and validate explicit shared interior subtree rules.
    let mut shared_subtrees = Vec::new();
    let mut all_subtree_sources: BTreeSet<Vec<usize>> = BTreeSet::new();
    let mut all_subtree_targets: BTreeSet<Vec<usize>> = BTreeSet::new();
    let mut explicit_subtree_source_ranges: Vec<(usize, usize)> = Vec::new();
    let mut explicit_subtree_target_ranges: Vec<(usize, usize)> = Vec::new();

    if let Some(sub_val) = obj.get("shared_subtrees")
        && !sub_val.is_null()
    {
        let arr = require_array(sub_val, "dag.sharing.shared_subtrees")?;
        if arr.len() > MAX_DAG_LEAVES {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_subtrees has {} rules (max {MAX_DAG_LEAVES})",
                arr.len()
            )));
        }
        if !arr.is_empty() && depth < 3 {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_subtrees requires dag.depth >= 3 so interior subtrees have distinct parent branches (got dag.depth = {depth})"
            )));
        }

        for (rule_idx, item) in arr.iter().enumerate() {
            let rctx = format!("dag.sharing.shared_subtrees[{rule_idx}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(robj, &rctx, &["source", "targets"])?;

            let source = parse_dag_prefix(
                require_field(robj, "source", &rctx)?,
                &format!("{rctx}.source"),
                depth,
                fan_out,
            )?;
            let level = source.len();
            let full_span = full_subtree_leaf_span(depth, level, fan_out).ok_or_else(|| {
                ConfigError::new(format!("{rctx}.source: subtree span overflows maximum"))
            })?;
            let src_range = prefix_leaf_range(&source, depth, fan_out, leaf_count);
            if src_range.1 <= src_range.0 {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?} matches zero leaves in dag (leaf_count={leaf_count})"
                )));
            }
            let src_span = src_range.1 - src_range.0;
            if src_span != full_span {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?} is a partial subtree ({src_span} leaves < full span {full_span}) and cannot be shared"
                )));
            }
            if !all_subtree_sources.insert(source.clone()) {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?}: duplicate source subtree (combine targets into one rule)"
                )));
            }
            explicit_subtree_source_ranges.push(src_range);

            let targets_arr = require_array(
                require_field(robj, "targets", &rctx)?,
                &format!("{rctx}.targets"),
            )?;
            if targets_arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{rctx}.targets must contain at least one target subtree"
                )));
            }
            if 1 + targets_arr.len() > max_fan_in {
                return Err(ConfigError::new(format!(
                    "{rctx}: fan-in {} (1 source + {} targets) exceeds max_fan_in ({max_fan_in})",
                    1 + targets_arr.len(),
                    targets_arr.len()
                )));
            }

            let mut rule_parents: BTreeSet<Vec<usize>> = BTreeSet::new();
            rule_parents.insert(source[..level - 1].to_vec());
            let mut targets = Vec::with_capacity(targets_arr.len());

            for (t_idx, tval) in targets_arr.iter().enumerate() {
                let tctx = format!("{rctx}.targets[{t_idx}]");
                let target = parse_dag_prefix(tval, &tctx, depth, fan_out)?;
                if target.len() != level {
                    return Err(ConfigError::new(format!(
                        "{tctx}: target depth {} must match source depth {level} to preserve acyclic fixed-depth path addressing",
                        target.len()
                    )));
                }
                let tgt_range = prefix_leaf_range(&target, depth, fan_out, leaf_count);
                if tgt_range.1 <= tgt_range.0 {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} matches zero leaves in dag (leaf_count={leaf_count})"
                    )));
                }
                let tgt_span = tgt_range.1 - tgt_range.0;
                if tgt_span != src_span {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} has leaf span {tgt_span}, differing from source span {src_span}"
                    )));
                }
                let parent = target[..level - 1].to_vec();
                if !rule_parents.insert(parent.clone()) {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} shares parent branch {parent:?} with source or another target in this rule; shared subtrees must span distinct parent branches"
                    )));
                }
                if !all_subtree_targets.insert(target.clone()) {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?}: duplicate target subtree across shared_subtrees rules"
                    )));
                }
                explicit_subtree_target_ranges.push(tgt_range);
                targets.push(target);
            }

            shared_subtrees.push(SharedSubtreeRule { source, targets });
        }

        // Cross-rule invariants: no alias chains, no nested targets, no source inside a target.
        for target in &all_subtree_targets {
            if all_subtree_sources.contains(target) {
                return Err(ConfigError::new(format!(
                    "dag.sharing.shared_subtrees: prefix {target:?} cannot be both a target and a source (chained aliases are forbidden)"
                )));
            }
            for other in &all_subtree_targets {
                if target != other && prefix_is_ancestor(target, other) {
                    return Err(ConfigError::new(format!(
                        "dag.sharing.shared_subtrees: target {other:?} is nested inside target {target:?}"
                    )));
                }
            }
            for source in &all_subtree_sources {
                if prefix_is_ancestor(target, source) {
                    return Err(ConfigError::new(format!(
                        "dag.sharing.shared_subtrees: source {source:?} lies inside target {target:?}"
                    )));
                }
            }
        }
    }

    // 2. Parse and validate explicit shared leaf rules.
    let mut shared_leaves = Vec::new();
    let mut all_leaf_sources: BTreeSet<usize> = BTreeSet::new();
    let mut all_leaf_targets: BTreeSet<usize> = BTreeSet::new();

    if let Some(leaf_val) = obj.get("shared_leaves")
        && !leaf_val.is_null()
    {
        let arr = require_array(leaf_val, "dag.sharing.shared_leaves")?;
        if arr.len() > MAX_DAG_LEAVES {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_leaves has {} rules (max {MAX_DAG_LEAVES})",
                arr.len()
            )));
        }

        for (rule_idx, item) in arr.iter().enumerate() {
            let rctx = format!("dag.sharing.shared_leaves[{rule_idx}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(robj, &rctx, &["source", "targets"])?;

            let source = require_usize(robj, "source", &rctx)?;
            if source >= leaf_count {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: leaf index {source} out of range (dag leaf_count: {leaf_count})"
                )));
            }
            if explicit_subtree_target_ranges
                .iter()
                .any(|&(s, e)| source >= s && source < e)
            {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: leaf {source} falls inside a shared_subtrees target; reference the canonical source leaf instead"
                )));
            }
            if !all_leaf_sources.insert(source) {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: duplicate source leaf {source} (combine targets into one rule)"
                )));
            }

            let targets_arr = require_array(
                require_field(robj, "targets", &rctx)?,
                &format!("{rctx}.targets"),
            )?;
            if targets_arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{rctx}.targets must contain at least one target leaf"
                )));
            }
            if 1 + targets_arr.len() > max_fan_in {
                return Err(ConfigError::new(format!(
                    "{rctx}: fan-in {} (1 source + {} targets) exceeds max_fan_in ({max_fan_in})",
                    1 + targets_arr.len(),
                    targets_arr.len()
                )));
            }

            let mut rule_parents: BTreeSet<usize> = BTreeSet::new();
            rule_parents.insert(source / fan_out);
            let mut targets = Vec::with_capacity(targets_arr.len());

            for (t_idx, tval) in targets_arr.iter().enumerate() {
                let tctx = format!("{rctx}.targets[{t_idx}]");
                let target = tval.as_usize().ok_or_else(|| {
                    ConfigError::new(format!("{tctx}: expected non-negative leaf index"))
                })?;
                if target >= leaf_count {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf index {target} out of range (dag leaf_count: {leaf_count})"
                    )));
                }
                if explicit_subtree_target_ranges
                    .iter()
                    .any(|&(s, e)| target >= s && target < e)
                {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf {target} falls inside a shared_subtrees target and cannot be independently aliased"
                    )));
                }
                let parent = target / fan_out;
                if !rule_parents.insert(parent) {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf {target} shares parent branch {parent} with source or another target in this rule; shared leaves must span distinct parent branches"
                    )));
                }
                if !all_leaf_targets.insert(target) {
                    return Err(ConfigError::new(format!(
                        "{tctx}: duplicate target leaf {target} across shared_leaves rules"
                    )));
                }
                targets.push(target);
            }

            shared_leaves.push(SharedLeafRule { source, targets });
        }

        for &target in &all_leaf_targets {
            if all_leaf_sources.contains(&target) {
                return Err(ConfigError::new(format!(
                    "dag.sharing.shared_leaves: leaf {target} cannot be both a target and a source (chained aliases are forbidden)"
                )));
            }
        }
    }

    // 3. Parse and validate seeded parameterized subtree & leaf sharing.
    let subtree_share_bps = optional_u64(obj, "subtree_share_bps", ctx)?.unwrap_or(0);
    if subtree_share_bps > 10_000 {
        return Err(ConfigError::new(format!(
            "{ctx}.subtree_share_bps ({subtree_share_bps}) exceeds 10000"
        )));
    }
    let subtree_depth_raw = optional_usize(obj, "subtree_depth", ctx)?;
    if subtree_share_bps == 0 && subtree_depth_raw.is_some() {
        return Err(ConfigError::new(format!(
            "{ctx}.subtree_depth is only valid when subtree_share_bps > 0"
        )));
    }

    let mut eligible_param_subtrees: Vec<usize> = Vec::new();
    let subtree_depth = if subtree_share_bps > 0 {
        if depth < 3 {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_share_bps > 0 requires dag.depth >= 3 (got {depth})"
            )));
        }
        let d = subtree_depth_raw.unwrap_or(depth - 1);
        if d < 2 || d >= depth {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_depth ({d}) must satisfy 2 <= subtree_depth < dag.depth ({depth})"
            )));
        }
        let full_span = full_subtree_leaf_span(depth, d, fan_out).ok_or_else(|| {
            ConfigError::new(format!("{ctx}.subtree_depth: subtree span overflows"))
        })?;
        let total_full_nodes = leaf_count / full_span;
        let mut parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
        for node_idx in 0..total_full_nodes {
            let range = (node_idx * full_span, (node_idx + 1) * full_span);
            let overlaps_explicit_subtree = explicit_subtree_source_ranges
                .iter()
                .chain(explicit_subtree_target_ranges.iter())
                .any(|&r| ranges_overlap(range, r));
            let overlaps_explicit_leaf = all_leaf_sources
                .iter()
                .chain(all_leaf_targets.iter())
                .any(|&l| l >= range.0 && l < range.1);
            if !overlaps_explicit_subtree && !overlaps_explicit_leaf {
                eligible_param_subtrees.push(node_idx);
                *parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
        }
        if parent_counts.len() < 2 {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_share_bps > 0 requires at least 2 distinct parent branches with eligible full subtrees at depth {d} (found {})",
                parent_counts.len()
            )));
        }
        Some(d)
    } else {
        None
    };

    let leaf_share_bps = optional_u64(obj, "leaf_share_bps", ctx)?.unwrap_or(0);
    if leaf_share_bps > 10_000 {
        return Err(ConfigError::new(format!(
            "{ctx}.leaf_share_bps ({leaf_share_bps}) exceeds 10000"
        )));
    }
    if leaf_share_bps > 0 {
        if leaf_count <= fan_out {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_share_bps > 0 requires at least 2 parent branches (leaf_count={leaf_count} must exceed fan_out={fan_out})"
            )));
        }
        let mut eligible_leaf_parents: BTreeSet<usize> = BTreeSet::new();
        for leaf_idx in 0..leaf_count {
            if all_leaf_sources.contains(&leaf_idx) || all_leaf_targets.contains(&leaf_idx) {
                continue;
            }
            if explicit_subtree_target_ranges
                .iter()
                .any(|&(s, e)| leaf_idx >= s && leaf_idx < e)
            {
                continue;
            }
            eligible_leaf_parents.insert(leaf_idx / fan_out);
        }
        if eligible_leaf_parents.len() < 2 {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_share_bps > 0 requires at least 2 distinct parent branches with eligible leaves (found {})",
                eligible_leaf_parents.len()
            )));
        }
        // When parameterized subtree sharing operates at depth - 1 (leaf-parent
        // level), verify at least 2 canonical leaf parent branches are
        // guaranteed to remain after subtree aliasing under every seed.
        if subtree_share_bps > 0
            && subtree_depth == Some(depth - 1)
            && !eligible_param_subtrees.is_empty()
        {
            let eligible_sub_set: BTreeSet<usize> =
                eligible_param_subtrees.iter().copied().collect();
            let outside_parents = eligible_leaf_parents
                .iter()
                .filter(|p| !eligible_sub_set.contains(p))
                .count();
            let desired_sub =
                ((((eligible_param_subtrees.len() as u128) * u128::from(subtree_share_bps) + 5_000)
                    / 10_000) as usize)
                    .clamp(1, eligible_param_subtrees.len().saturating_sub(1));
            let mut sub_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
            for &node_idx in &eligible_param_subtrees {
                *sub_parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
            let max_in_one_parent = sub_parent_counts.values().copied().max().unwrap_or(0);
            let min_canonical_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(desired_sub)
                .max(max_in_one_parent)
                .max(eligible_param_subtrees.len().div_ceil(max_fan_in));
            if outside_parents.saturating_add(min_canonical_subtrees) < 2 {
                return Err(ConfigError::new(format!(
                    "{ctx}: combined subtree_share_bps and leaf_share_bps cannot guarantee at least 2 surviving leaf parent branches"
                )));
            }
        }
    }

    if shared_leaves.is_empty()
        && shared_subtrees.is_empty()
        && leaf_share_bps == 0
        && subtree_share_bps == 0
    {
        return Err(ConfigError::new(format!(
            "{ctx}: must specify at least one of 'shared_leaves', 'shared_subtrees', 'leaf_share_bps' > 0, or 'subtree_share_bps' > 0"
        )));
    }

    if publish_mode == FixturePublishMode::Public {
        validate_public_sharing_invariants(
            depth,
            fan_out,
            leaf_count,
            min_leaf_bytes,
            max_leaf_bytes,
            max_fan_in,
            &shared_leaves,
            &shared_subtrees,
            subtree_share_bps,
            subtree_depth,
            &eligible_param_subtrees,
            leaf_share_bps,
        )?;
    }

    Ok(DagSharingSpec {
        shared_leaves,
        shared_subtrees,
        leaf_share_bps,
        subtree_share_bps,
        subtree_depth,
        max_fan_in,
    })
}

fn node_idx_to_prefix(mut node_idx: usize, level: usize, fan_out: usize) -> Vec<usize> {
    let mut digits = vec![0usize; level];
    for slot in digits.iter_mut().rev() {
        *slot = node_idx % fan_out;
        node_idx /= fan_out;
    }
    digits
}

fn prefix_to_node_idx(prefix: &[usize], fan_out: usize) -> usize {
    let mut idx = 0usize;
    for &d in prefix {
        idx = idx.saturating_mul(fan_out).saturating_add(d);
    }
    idx
}

fn level_node_count_cfg(level: usize, depth: usize, fan_out: usize, leaf_count: usize) -> usize {
    if level == 0 {
        return 1;
    }
    if level >= depth {
        return leaf_count;
    }
    let mut span: u128 = 1;
    for _ in level..depth {
        span = span.saturating_mul(fan_out as u128);
    }
    (leaf_count as u128).div_ceil(span) as usize
}

/// In unencrypted `public` mode, both `DagNode::Leaf` and `DagNode::Branch`
/// encodings are deterministic content addressing (`WriteEncryption::None`).
///
/// Enforce canonical branch uniqueness and physical visible-link `max_fan_in`
/// against the actual deterministic leaf payload equivalence classes (for fixed
/// leaf sizes, where every leaf's `Cid` equivalence class is fixed at parse
/// time; variable-size public manifests are additionally checked against actual
/// encoded `Cid`s in `dag_workload::build_shared_synthetic_dag`), and verify at
/// least one non-collapsing, fan-in-safe cross-branch pair exists for
/// parameterized sharing.
#[allow(clippy::too_many_arguments)]
fn validate_public_sharing_invariants(
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
    min_leaf_bytes: usize,
    max_leaf_bytes: usize,
    max_fan_in: usize,
    shared_leaves: &[SharedLeafRule],
    shared_subtrees: &[SharedSubtreeRule],
    subtree_share_bps: u64,
    subtree_depth: Option<usize>,
    eligible_param_subtrees: &[usize],
    leaf_share_bps: u64,
) -> Result<(), ConfigError> {
    let mut subtree_aliases_by_level: BTreeMap<usize, BTreeMap<usize, usize>> = BTreeMap::new();
    for rule in shared_subtrees {
        let level = rule.source.len();
        let src_idx = prefix_to_node_idx(&rule.source, fan_out);
        let level_map = subtree_aliases_by_level.entry(level).or_default();
        for tgt in &rule.targets {
            level_map.insert(prefix_to_node_idx(tgt, fan_out), src_idx);
        }
    }

    let is_under_target = |level: usize, node_idx: usize| -> bool {
        let mut anc = node_idx;
        for anc_level in (1..level).rev() {
            anc /= fan_out;
            if subtree_aliases_by_level
                .get(&anc_level)
                .is_some_and(|m| m.contains_key(&anc))
            {
                return true;
            }
        }
        false
    };

    let mut leaf_aliases: BTreeMap<usize, usize> = BTreeMap::new();
    let mut explicit_leaves: BTreeSet<usize> = BTreeSet::new();
    for rule in shared_leaves {
        explicit_leaves.insert(rule.source);
        for &tgt in &rule.targets {
            explicit_leaves.insert(tgt);
            leaf_aliases.insert(tgt, rule.source);
        }
    }

    let fixed_leaf_classes = (min_leaf_bytes == max_leaf_bytes).then(|| {
        crate::dag_workload::public_fixed_leaf_equivalence_classes(leaf_count, min_leaf_bytes)
    });

    if let Some(classes) = &fixed_leaf_classes {
        let leaf_parent_count = level_node_count_cfg(depth - 1, depth, fan_out, leaf_count);
        let base_canonical_leaf_parents = (0..leaf_parent_count)
            .filter(|&p| {
                !is_under_target(depth - 1, p)
                    && !subtree_aliases_by_level
                        .get(&(depth - 1))
                        .is_some_and(|m| m.contains_key(&p))
            })
            .count();

        let min_canonical_leaf_parents = if subtree_share_bps > 0
            && let Some(sub_d) = subtree_depth
            && !eligible_param_subtrees.is_empty()
        {
            let desired_sub =
                ((((eligible_param_subtrees.len() as u128) * u128::from(subtree_share_bps) + 5_000)
                    / 10_000) as usize)
                    .clamp(1, eligible_param_subtrees.len().saturating_sub(1));
            let mut sub_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
            for &node_idx in eligible_param_subtrees {
                *sub_parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
            let max_in_one_parent = sub_parent_counts.values().copied().max().unwrap_or(0);
            let min_canonical_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(desired_sub)
                .max(max_in_one_parent)
                .max(eligible_param_subtrees.len().div_ceil(max_fan_in));
            let max_aliased_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(min_canonical_subtrees);
            let mut leaf_parents_per_sub = 1usize;
            for _ in sub_d..(depth - 1) {
                leaf_parents_per_sub = leaf_parents_per_sub.saturating_mul(fan_out);
            }
            base_canonical_leaf_parents
                .saturating_sub(max_aliased_subtrees.saturating_mul(leaf_parents_per_sub))
        } else {
            base_canonical_leaf_parents
        };

        let distinct_leaf_classes: BTreeSet<usize> = (0..leaf_count)
            .filter(|&i| !is_under_target(depth, i) && !leaf_aliases.contains_key(&i))
            .map(|i| classes[i])
            .collect();
        let max_supported_leaf_parents = distinct_leaf_classes.len().saturating_mul(max_fan_in);
        if min_canonical_leaf_parents > max_supported_leaf_parents {
            return Err(ConfigError::new(format!(
                "dag.sharing: in 'public' mode with leaf_bytes={min_leaf_bytes}, at least {min_canonical_leaf_parents} canonical leaf parent branches cannot be satisfied by only {} distinct generated leaf CIDs under max_fan_in={max_fan_in} (at most {max_supported_leaf_parents} parent-leaf links without collapsing canonical branches or exceeding max_fan_in; increase leaf_bytes or switch to 'keyed'/'keyed_envelope' mode)",
                distinct_leaf_classes.len(),
            )));
        }
    }

    // Bottom-up equivalence-class simulation across levels depth -> 1.
    let mut child_ids: Vec<Option<usize>> = (0..leaf_count)
        .map(|i| {
            if is_under_target(depth, i) {
                None
            } else {
                let canon = leaf_aliases.get(&i).copied().unwrap_or(i);
                Some(fixed_leaf_classes.as_ref().map_or(canon, |c| c[canon]))
            }
        })
        .collect();

    let mut parent_tuples_by_child_level: BTreeMap<usize, BTreeMap<usize, Vec<usize>>> =
        BTreeMap::new();
    let mut child_classes_by_level: BTreeMap<usize, Vec<usize>> = BTreeMap::new();

    for level in (1..depth).rev() {
        child_classes_by_level.insert(
            level + 1,
            child_ids.iter().map(|id| id.unwrap_or(0)).collect(),
        );
        let level_count = level_node_count_cfg(level, depth, fan_out, leaf_count);
        let child_count = child_ids.len();
        let mut seen_tuples: BTreeMap<Vec<usize>, usize> = BTreeMap::new();
        let mut tuples_at_level: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        let mut child_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
        let mut next_ids: Vec<Option<usize>> = vec![None; level_count];

        for (node_idx, slot) in next_ids.iter_mut().enumerate() {
            let is_target = subtree_aliases_by_level
                .get(&level)
                .is_some_and(|m| m.contains_key(&node_idx));
            if is_under_target(level, node_idx) || is_target {
                continue;
            }
            let start = node_idx * fan_out;
            let end = (start + fan_out).min(child_count);
            let tuple: Vec<usize> = child_ids[start..end]
                .iter()
                .map(|id| id.expect("canonical parent child id exists"))
                .collect();
            if let Some(&prev_idx) = seen_tuples.get(&tuple) {
                let prev_prefix = node_idx_to_prefix(prev_idx, level, fan_out);
                let cur_prefix = node_idx_to_prefix(node_idx, level, fan_out);
                return Err(ConfigError::new(format!(
                    "dag.sharing: in 'public' mode, canonical branches {prev_prefix:?} and {cur_prefix:?} at depth {level} encode identical child CID tuples and collapse to the same CID (keep at least one child distinct, increase leaf_bytes, use 'shared_subtrees', or switch to 'keyed'/'keyed_envelope' mode)"
                )));
            }
            let unique_children: BTreeSet<usize> = tuple.iter().copied().collect();
            for child_cls in unique_children {
                let count = child_parent_counts.entry(child_cls).or_insert(0);
                *count += 1;
                if *count > max_fan_in {
                    let child_kind = if level + 1 == depth { "leaf" } else { "branch" };
                    return Err(ConfigError::new(format!(
                        "dag.sharing: in 'public' mode, generated physical {child_kind} CID (canonical index {child_cls}) at depth {} has {count} distinct parent branches, exceeding max_fan_in ({max_fan_in}); increase leaf_bytes, raise max_fan_in, or switch to 'keyed'/'keyed_envelope' mode",
                        level + 1,
                    )));
                }
            }
            seen_tuples.insert(tuple.clone(), node_idx);
            tuples_at_level.insert(node_idx, tuple);
            *slot = Some(node_idx);
        }

        parent_tuples_by_child_level.insert(level + 1, tuples_at_level);

        if let Some(level_map) = subtree_aliases_by_level.get(&level) {
            for (&tgt, &src) in level_map {
                if !is_under_target(level, tgt) {
                    next_ids[tgt] = next_ids[src];
                }
            }
        }
        child_ids = next_ids;
    }

    // Verify parameterized subtree_share_bps has at least one non-collapsing,
    // fan-in-safe cross-branch pair in `public` mode.
    if subtree_share_bps > 0
        && let Some(sub_d) = subtree_depth
        && let Some(parent_tuples) = parent_tuples_by_child_level.get(&sub_d)
        && let Some(sub_classes) = child_classes_by_level.get(&sub_d)
        && !has_valid_public_sharing_pair(
            eligible_param_subtrees,
            fan_out,
            max_fan_in,
            sub_classes,
            parent_tuples,
        )
    {
        return Err(ConfigError::new(format!(
            "dag.sharing.subtree_share_bps > 0 in 'public' mode has no cross-branch subtree pair at depth {sub_d} that satisfies max_fan_in ({max_fan_in}) without collapsing two canonical parent branches to the same CID"
        )));
    }

    // Verify parameterized leaf_share_bps has at least one non-collapsing,
    // fan-in-safe cross-branch pair in `public` mode.
    if leaf_share_bps > 0 {
        let eligible_leaves: Vec<usize> = (0..leaf_count)
            .filter(|&i| !explicit_leaves.contains(&i) && !is_under_target(depth, i))
            .collect();
        if let Some(parent_tuples) = parent_tuples_by_child_level.get(&depth)
            && let Some(leaf_classes) = child_classes_by_level.get(&depth)
            && !has_valid_public_sharing_pair(
                &eligible_leaves,
                fan_out,
                max_fan_in,
                leaf_classes,
                parent_tuples,
            )
        {
            return Err(ConfigError::new(format!(
                "dag.sharing.leaf_share_bps > 0 in 'public' mode has no cross-branch leaf pair that satisfies max_fan_in ({max_fan_in}) without collapsing two canonical parent branches to the same CID"
            )));
        }
    }

    Ok(())
}

fn has_valid_public_sharing_pair(
    eligible: &[usize],
    fan_out: usize,
    max_fan_in: usize,
    child_classes: &[usize],
    parent_tuples: &BTreeMap<usize, Vec<usize>>,
) -> bool {
    let used: BTreeSet<&Vec<usize>> = parent_tuples.values().collect();
    let mut class_parents: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for (&parent_idx, tuple) in parent_tuples {
        for &cls in tuple {
            class_parents.entry(cls).or_default().insert(parent_idx);
        }
    }
    for &cand in eligible {
        let cand_parent = cand / fan_out;
        let cand_slot = cand % fan_out;
        let Some(base_tuple) = parent_tuples.get(&cand_parent) else {
            continue;
        };
        let cand_cls = base_tuple[cand_slot];
        for &src in eligible {
            if src / fan_out == cand_parent {
                continue;
            }
            let src_cls = child_classes[src];
            if src_cls == cand_cls {
                continue;
            }
            let Some(src_parents) = class_parents.get(&src_cls) else {
                continue;
            };
            if src_parents.contains(&cand_parent) || src_parents.len() >= max_fan_in {
                continue;
            }
            let mut updated = base_tuple.clone();
            updated[cand_slot] = src_cls;
            if !used.contains(&updated) {
                return true;
            }
        }
    }
    false
}

fn parse_replication(
    val: &JsonValue,
    honest_count: usize,
    windows: &ScenarioWindows,
) -> Result<ReplicationScheduleSpec, ConfigError> {
    let ctx = "replication";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "enabled",
            "k_target",
            "reconcile_interval_ms",
            "reconcile_interval_ns",
            "initial_jitter_max_ms",
            "initial_jitter_max_ns",
            "wake_jitter_max_ms",
            "wake_jitter_max_ns",
            "participating_hosts",
            "host_budgets",
            "volunteer_all_tracked_roots",
            "volunteer_hosts",
            "discover_roots_from_peers",
            "accept_announced_roots",
            "auto_track_published_roots",
            "announce_initial_roots",
            "max_tracked_roots",
            "warmup_convergence_ms",
            "warmup_convergence_ns",
        ],
    )?;

    let enabled = optional_bool(obj, "enabled", ctx)?.unwrap_or(true);
    let k_target = optional_usize(obj, "k_target", ctx)?.unwrap_or(DEFAULT_REPLICATION_K_TARGET);
    if k_target == 0 {
        return Err(ConfigError::new("replication.k_target must be >= 1"));
    }

    let reconcile_interval =
        parse_optional_duration(obj, "reconcile_interval_ms", "reconcile_interval_ns", ctx)?
            .unwrap_or(DEFAULT_RECONCILE_INTERVAL);
    let initial_jitter_max =
        parse_optional_duration(obj, "initial_jitter_max_ms", "initial_jitter_max_ns", ctx)?
            .unwrap_or_else(|| reconcile_interval.min(DEFAULT_RECONCILE_INTERVAL));
    let wake_jitter_max =
        parse_optional_duration(obj, "wake_jitter_max_ms", "wake_jitter_max_ns", ctx)?
            .unwrap_or(DEFAULT_REPLICATION_WAKE_JITTER_MAX);

    let participating_hosts = match obj.get("participating_hosts") {
        None | Some(JsonValue::Null) => (0..honest_count).collect(),
        Some(v) => {
            let list = parse_host_index_list(v, "replication.participating_hosts", honest_count)?;
            if enabled && list.is_empty() {
                return Err(ConfigError::new(
                    "replication.participating_hosts must not be empty when replication is enabled",
                ));
            }
            list
        }
    };

    let mut host_budgets = BTreeMap::new();
    if let Some(bval) = obj.get("host_budgets")
        && !bval.is_null()
    {
        let bobj = require_object(bval, "replication.host_budgets")?;
        for (k, v) in bobj {
            let idx = k.parse::<usize>().map_err(|_| {
                ConfigError::new(format!(
                    "replication.host_budgets: invalid host index key '{k}'"
                ))
            })?;
            if idx >= honest_count {
                return Err(ConfigError::new(format!(
                    "replication.host_budgets.{k}: host index {idx} out of range (honest hosts: 0..{honest_count})"
                )));
            }
            let budget = v.as_u64().ok_or_else(|| {
                ConfigError::new(format!(
                    "replication.host_budgets.{k}: expected non-negative integer bytes"
                ))
            })?;
            host_budgets.insert(idx, budget);
        }
    }

    let volunteer_all_tracked_roots =
        optional_bool(obj, "volunteer_all_tracked_roots", ctx)?.unwrap_or(false);
    let volunteer_hosts: BTreeSet<usize> = match obj.get("volunteer_hosts") {
        None | Some(JsonValue::Null) => BTreeSet::new(),
        Some(v) => parse_host_index_list(v, "replication.volunteer_hosts", honest_count)?
            .into_iter()
            .collect(),
    };
    let discover_roots_from_peers =
        optional_bool(obj, "discover_roots_from_peers", ctx)?.unwrap_or(true);
    let accept_announced_roots = optional_bool(obj, "accept_announced_roots", ctx)?.unwrap_or(true);
    let auto_track_published_roots =
        optional_bool(obj, "auto_track_published_roots", ctx)?.unwrap_or(true);
    let announce_initial_roots = optional_bool(obj, "announce_initial_roots", ctx)?.unwrap_or(true);

    let max_tracked_roots =
        optional_usize(obj, "max_tracked_roots", ctx)?.unwrap_or(MAX_TRACKED_ROOTS_LIMIT);
    if max_tracked_roots == 0 || max_tracked_roots > MAX_TRACKED_ROOTS_LIMIT {
        return Err(ConfigError::new(format!(
            "replication.max_tracked_roots ({max_tracked_roots}) must be in 1..={MAX_TRACKED_ROOTS_LIMIT}"
        )));
    }

    let warmup_convergence_window =
        parse_optional_duration(obj, "warmup_convergence_ms", "warmup_convergence_ns", ctx)?
            .unwrap_or(windows.warmup);
    if warmup_convergence_window.as_nanos() > windows.t_end_ns() {
        return Err(ConfigError::new(format!(
            "replication.warmup_convergence ({}ns) exceeds scenario window end ({}ns)",
            warmup_convergence_window.as_nanos(),
            windows.t_end_ns()
        )));
    }

    Ok(ReplicationScheduleSpec {
        enabled,
        k_target,
        reconcile_interval,
        initial_jitter_max,
        wake_jitter_max,
        participating_hosts,
        host_budgets,
        volunteer_all_tracked_roots,
        volunteer_hosts,
        discover_roots_from_peers,
        accept_announced_roots,
        auto_track_published_roots,
        announce_initial_roots,
        max_tracked_roots,
        warmup_convergence_window,
    })
}

fn parse_host_selection(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
) -> Result<HostSelectionSpec, ConfigError> {
    let explicit_hosts = match obj.get("hosts") {
        None | Some(JsonValue::Null) => None,
        Some(v) => Some(parse_host_index_list(
            v,
            &format!("{ctx}.hosts"),
            honest_count,
        )?),
    };
    let fraction_bps = optional_u64(obj, "fraction_bps", ctx)?;
    let fraction = optional_f64(obj, "fraction", ctx)?;
    let include_original_publisher =
        optional_bool(obj, "include_original_publisher", ctx)?.unwrap_or(false);

    if fraction_bps.is_some() && fraction.is_some() {
        return Err(ConfigError::new(format!(
            "{ctx}: specify either 'fraction_bps' or 'fraction', not both"
        )));
    }
    let resolved_bps = match (fraction_bps, fraction) {
        (Some(bps), None) => {
            if bps == 0 || bps > 10_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.fraction_bps ({bps}) must be in 1..=10000"
                )));
            }
            Some(bps)
        }
        (None, Some(f)) => {
            if !(f > 0.0 && f <= 1.0) {
                return Err(ConfigError::new(format!(
                    "{ctx}.fraction ({f}) must be in (0.0, 1.0]"
                )));
            }
            let bps = ((f * 10_000.0).round() as u64).clamp(1, 10_000);
            Some(bps)
        }
        (None, None) => None,
        (Some(_), Some(_)) => unreachable!(),
    };

    match (explicit_hosts, resolved_bps) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either explicit 'hosts' or 'fraction'/'fraction_bps', not both"
        ))),
        (Some(mut list), None) => {
            if include_original_publisher && !list.contains(&primary_pub_idx) {
                list.push(primary_pub_idx);
            }
            if list.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.hosts must specify at least one host"
                )));
            }
            Ok(HostSelectionSpec::Explicit(list))
        }
        (None, Some(bps)) => Ok(HostSelectionSpec::Fraction {
            fraction_bps: bps,
            include_original_publisher,
        }),
        (None, None) => {
            if include_original_publisher {
                Ok(HostSelectionSpec::Explicit(vec![primary_pub_idx]))
            } else {
                Err(ConfigError::new(format!(
                    "{ctx}: must specify 'hosts', 'fraction'/'fraction_bps', or 'include_original_publisher: true'"
                )))
            }
        }
    }
}

fn parse_departures(
    val: &JsonValue,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<Vec<DepartureEventSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_departure(
            val,
            "departures",
            honest_count,
            primary_pub_idx,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_departure(
                    item,
                    &format!("departures[{i}]"),
                    honest_count,
                    primary_pub_idx,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "departures: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_departure(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<DepartureEventSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "repair_horizon_ms",
            "repair_horizon_ns",
            "hosts",
            "fraction_bps",
            "fraction",
            "include_original_publisher",
            "k_target",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: departure time {}ns must be strictly less than window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let repair_horizon =
        parse_optional_duration(obj, "repair_horizon_ms", "repair_horizon_ns", ctx)?
            .unwrap_or_else(|| DurationNs::from_nanos(t_end - at.as_nanos()));
    if repair_horizon.is_zero() {
        return Err(ConfigError::new(format!(
            "{ctx}: repair_horizon (W_repair) must be > 0"
        )));
    }
    let deadline = at.as_nanos().checked_add(repair_horizon.as_nanos());
    if deadline.is_none_or(|d| d > t_end) {
        return Err(ConfigError::new(format!(
            "{ctx}: at + repair_horizon exceeds scenario window end {t_end}ns"
        )));
    }

    let selection = parse_host_selection(obj, ctx, honest_count, primary_pub_idx)?;
    let k_target_override = optional_usize(obj, "k_target", ctx)?;
    if k_target_override == Some(0) {
        return Err(ConfigError::new(format!("{ctx}.k_target must be >= 1")));
    }

    Ok(DepartureEventSpec {
        at_ns: at.as_nanos(),
        repair_horizon_ns: repair_horizon.as_nanos(),
        selection,
        k_target_override,
    })
}

fn parse_sleep_outages(
    val: &JsonValue,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<Vec<SleepOutageSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_sleep_outage(
            val,
            "sleep_outages",
            honest_count,
            primary_pub_idx,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_sleep_outage(
                    item,
                    &format!("sleep_outages[{i}]"),
                    honest_count,
                    primary_pub_idx,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "sleep_outages: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_sleep_outage(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<SleepOutageSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "hosts",
            "fraction_bps",
            "fraction",
            "include_original_publisher",
            "sleep_at_ms",
            "sleep_at_ns",
            "duration_ms",
            "duration_ns",
            "wake_at_ms",
            "wake_at_ns",
            "repeat_interval_ms",
            "repeat_interval_ns",
            "until_ms",
            "until_ns",
            "stagger_max_ms",
            "stagger_max_ns",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let selection = parse_host_selection(obj, ctx, honest_count, primary_pub_idx)?;
    let sleep_at = parse_required_duration(obj, "sleep_at_ms", "sleep_at_ns", ctx)?;
    if sleep_at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: sleep_at {}ns must be strictly less than window end {t_end}ns",
            sleep_at.as_nanos()
        )));
    }

    let duration_opt = parse_optional_duration(obj, "duration_ms", "duration_ns", ctx)?;
    let wake_at_opt = parse_optional_duration(obj, "wake_at_ms", "wake_at_ns", ctx)?;
    let duration = match (duration_opt, wake_at_opt) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::new(format!(
                "{ctx}: specify either 'duration_*' or 'wake_at_*', not both"
            )));
        }
        (Some(d), None) => d,
        (None, Some(w)) => {
            if w <= sleep_at {
                return Err(ConfigError::new(format!(
                    "{ctx}: wake_at must be strictly greater than sleep_at"
                )));
            }
            DurationNs::from_nanos(w.as_nanos() - sleep_at.as_nanos())
        }
        (None, None) => {
            return Err(ConfigError::new(format!(
                "{ctx}: must specify 'duration_ms'/'duration_ns' or 'wake_at_ms'/'wake_at_ns'"
            )));
        }
    };
    if duration.is_zero() {
        return Err(ConfigError::new(format!("{ctx}: duration must be > 0")));
    }

    let repeat_interval =
        parse_optional_duration(obj, "repeat_interval_ms", "repeat_interval_ns", ctx)?;
    if let Some(rep) = repeat_interval
        && rep <= duration
    {
        return Err(ConfigError::new(format!(
            "{ctx}: repeat_interval must be strictly greater than sleep duration"
        )));
    }

    let until = parse_optional_duration(obj, "until_ms", "until_ns", ctx)?
        .unwrap_or_else(|| DurationNs::from_nanos(t_end));
    if until < sleep_at || until.as_nanos() > t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: until must lie within [sleep_at, t_end]"
        )));
    }

    let stagger_max = parse_optional_duration(obj, "stagger_max_ms", "stagger_max_ns", ctx)?
        .unwrap_or(DurationNs::ZERO);

    if repeat_interval.is_none()
        && sleep_at
            .as_nanos()
            .checked_add(duration.as_nanos())
            .is_none_or(|w| w > t_end)
    {
        return Err(ConfigError::new(format!(
            "{ctx}: non-repeating sleep_at + duration exceeds scenario window end {t_end}ns"
        )));
    }

    Ok(SleepOutageSpec {
        selection,
        sleep_at_ns: sleep_at.as_nanos(),
        duration_ns: duration.as_nanos(),
        repeat_interval_ns: repeat_interval.map(DurationNs::as_nanos),
        until_ns: until.as_nanos(),
        stagger_max_ns: stagger_max.as_nanos(),
    })
}

fn parse_edits(
    val: &JsonValue,
    honest_count: usize,
    dataset: &DatasetSpec,
    windows: &ScenarioWindows,
) -> Result<Vec<EditEventSpec>, ConfigError> {
    let DatasetSpec::Dag(dag) = dataset else {
        return Err(ConfigError::new(
            "edits schedule block requires a 'dag' dataset specification",
        ));
    };

    let edits = match val {
        JsonValue::Object(_) => vec![parse_single_edit(val, "edits", honest_count, dag, windows)?],
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_edit(item, &format!("edits[{i}]"), honest_count, dag, windows)
            })
            .collect::<Result<Vec<_>, _>>()?,
        other => {
            return Err(ConfigError::new(format!(
                "edits: expected object or array, found {}",
                other.type_name()
            )));
        }
    };

    for i in 1..edits.len() {
        if edits[i].at_ns < edits[i - 1].at_ns {
            return Err(ConfigError::new(format!(
                "edits[{i}].at ({}ns) must be >= edits[{}].at ({}ns) so edition indices remain chronological",
                edits[i].at_ns,
                i - 1,
                edits[i - 1].at_ns
            )));
        }
        let prev_end = edits[i - 1]
            .at_ns
            .saturating_add(edits[i - 1].convergence_deadline_ns);
        if edits[i].at_ns < prev_end {
            return Err(ConfigError::new(format!(
                "edits[{i}].at ({}ns) overlaps preceding edit window edits[{}] [{}ns, {prev_end}ns]; sequential edits must have non-overlapping windows",
                edits[i].at_ns,
                i - 1,
                edits[i - 1].at_ns
            )));
        }
    }

    Ok(edits)
}

fn parse_single_edit(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    dag: &DagSpec,
    windows: &ScenarioWindows,
) -> Result<EditEventSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "convergence_deadline_ms",
            "convergence_deadline_ns",
            "editor_host",
            "leaf_index",
            "leaf_selection",
            "subtree_prefix",
            "mutation",
            "new_leaf_bytes",
            "insert_bytes",
            "pin_new_root",
            "announce",
            "allow_remote_fetch",
            "allow_concurrent_reads",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: edit time {}ns must be strictly less than window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let deadline_dur = parse_optional_duration(
        obj,
        "convergence_deadline_ms",
        "convergence_deadline_ns",
        ctx,
    )?
    .unwrap_or_else(|| DurationNs::from_nanos(t_end - at.as_nanos()));
    if deadline_dur.is_zero() {
        return Err(ConfigError::new(format!(
            "{ctx}: convergence_deadline (W_edit_max) must be > 0"
        )));
    }
    if at
        .as_nanos()
        .checked_add(deadline_dur.as_nanos())
        .is_none_or(|d| d > t_end)
    {
        return Err(ConfigError::new(format!(
            "{ctx}: at + convergence_deadline exceeds scenario window end {t_end}ns"
        )));
    }

    let editor_host = optional_usize(obj, "editor_host", ctx)?.unwrap_or(dag.publisher_hosts[0]);
    if editor_host >= honest_count {
        return Err(ConfigError::new(format!(
            "{ctx}.editor_host: {editor_host} out of range (honest hosts: 0..{honest_count})"
        )));
    }

    let leaf_index = optional_usize(obj, "leaf_index", ctx)?;
    let leaf_selection = optional_str(obj, "leaf_selection", ctx)?;
    let subtree_prefix = match obj.get("subtree_prefix") {
        None | Some(JsonValue::Null) => None,
        Some(v) => {
            let arr = require_array(v, &format!("{ctx}.subtree_prefix"))?;
            if arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix must not be empty"
                )));
            }
            if dag.depth == 0 {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix is invalid when dag.depth == 0"
                )));
            }
            if arr.len() > dag.depth {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix length {} exceeds dag.depth ({})",
                    arr.len(),
                    dag.depth
                )));
            }
            let mut prefix = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                let d = item.as_usize().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.subtree_prefix[{idx}]: expected non-negative branch digit"
                    ))
                })?;
                if d >= dag.fan_out {
                    return Err(ConfigError::new(format!(
                        "{ctx}.subtree_prefix[{idx}]: digit {d} >= dag.fan_out ({})",
                        dag.fan_out
                    )));
                }
                prefix.push(d);
            }
            // Verify at least one leaf in `0..dag.leaf_count` falls under this prefix.
            let mut min_leaf_under_prefix: u128 = 0;
            for &digit in &prefix {
                min_leaf_under_prefix = min_leaf_under_prefix
                    .saturating_mul(dag.fan_out as u128)
                    .saturating_add(digit as u128);
            }
            for _ in prefix.len()..dag.depth {
                min_leaf_under_prefix = min_leaf_under_prefix.saturating_mul(dag.fan_out as u128);
            }
            if min_leaf_under_prefix >= dag.leaf_count as u128 {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix {prefix:?} matches zero leaves in dag (leaf_count={})",
                    dag.leaf_count
                )));
            }
            Some(prefix)
        }
    };

    let specified_targets = usize::from(leaf_index.is_some())
        + usize::from(leaf_selection.is_some())
        + usize::from(subtree_prefix.is_some());
    if specified_targets > 1 {
        return Err(ConfigError::new(format!(
            "{ctx}: specify at most one of 'leaf_index', 'leaf_selection', or 'subtree_prefix'"
        )));
    }

    let target = if let Some(idx) = leaf_index {
        if idx >= dag.leaf_count {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_index: {idx} out of range (dag leaf_count: {})",
                dag.leaf_count
            )));
        }
        EditTargetSpec::LeafIndex(idx)
    } else if let Some(prefix) = subtree_prefix {
        EditTargetSpec::SubtreePrefix(prefix)
    } else if let Some(sel) = leaf_selection {
        match sel {
            "seeded_random" => EditTargetSpec::SeededRandomLeaf,
            other => {
                return Err(ConfigError::new(format!(
                    "{ctx}.leaf_selection: invalid value '{other}' (expected 'seeded_random')"
                )));
            }
        }
    } else {
        EditTargetSpec::SeededRandomLeaf
    };

    let new_leaf_bytes = optional_usize(obj, "new_leaf_bytes", ctx)?;
    let insert_bytes = optional_usize(obj, "insert_bytes", ctx)?;
    let mutation = match optional_str(obj, "mutation", ctx)? {
        None | Some("in_place") => {
            if new_leaf_bytes.is_some() || insert_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'new_leaf_bytes'/'insert_bytes' are not valid for 'in_place' mutation"
                )));
            }
            EditMutationSpec::InPlace
        }
        Some("replace") => {
            if insert_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'insert_bytes' is only valid for 'prepend_insert' mutation"
                )));
            }
            if let Some(bytes) = new_leaf_bytes
                && (bytes == 0 || bytes > MAX_DAG_LEAF_BYTES)
            {
                return Err(ConfigError::new(format!(
                    "{ctx}.new_leaf_bytes ({bytes}) must be in 1..={MAX_DAG_LEAF_BYTES}"
                )));
            }
            EditMutationSpec::Replace { new_leaf_bytes }
        }
        Some("prepend_insert") => {
            if new_leaf_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'new_leaf_bytes' is only valid for 'replace' mutation"
                )));
            }
            let n = insert_bytes.unwrap_or(DEFAULT_PREPEND_INSERT_BYTES);
            if n == 0 || dag.max_leaf_bytes.saturating_add(n) > MAX_DAG_LEAF_BYTES {
                return Err(ConfigError::new(format!(
                    "{ctx}.insert_bytes ({n}) must be >= 1 and keep leaf bytes <= {MAX_DAG_LEAF_BYTES}"
                )));
            }
            EditMutationSpec::PrependInsert { insert_bytes: n }
        }
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.mutation: invalid value '{other}' (expected 'in_place', 'replace', or 'prepend_insert')"
            )));
        }
    };

    let pin_new_root = optional_bool(obj, "pin_new_root", ctx)?;
    let announce = optional_bool(obj, "announce", ctx)?.unwrap_or(true);
    let allow_remote_fetch = optional_bool(obj, "allow_remote_fetch", ctx)?.unwrap_or(false);
    let allow_concurrent_reads =
        optional_bool(obj, "allow_concurrent_reads", ctx)?.unwrap_or(false);

    Ok(EditEventSpec {
        at_ns: at.as_nanos(),
        convergence_deadline_ns: deadline_dur.as_nanos(),
        editor_host,
        target,
        mutation,
        pin_new_root,
        announce,
        allow_remote_fetch,
        allow_concurrent_reads,
    })
}

fn parse_edition_retirements(
    val: &JsonValue,
    honest_count: usize,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<Vec<EditionRetirementSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_retirement(
            val,
            "edition_retirements",
            honest_count,
            edits,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_retirement(
                    item,
                    &format!("edition_retirements[{i}]"),
                    honest_count,
                    edits,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "edition_retirements: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_retirement(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<EditionRetirementSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "edition",
            "hosts",
            "mode",
            "untrack_root",
            "grace_period_ms",
            "grace_period_ns",
            "remove_from_u_corpus",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() > t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: retirement time {}ns exceeds window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let edition = optional_usize(obj, "edition", ctx)?.unwrap_or(0);
    let total_editions = 1 + edits.len();
    if edition >= total_editions {
        return Err(ConfigError::new(format!(
            "{ctx}.edition ({edition}) out of range (scenario defines {total_editions} edition(s): 0..{total_editions})"
        )));
    }
    if edition > 0 && at.as_nanos() < edits[edition - 1].at_ns {
        return Err(ConfigError::new(format!(
            "{ctx}: cannot retire edition {edition} at {}ns before it is created at {}ns",
            at.as_nanos(),
            edits[edition - 1].at_ns
        )));
    }

    let hosts = match obj.get("hosts") {
        None | Some(JsonValue::Null) => None,
        Some(v) => {
            let list = parse_host_index_list(v, &format!("{ctx}.hosts"), honest_count)?;
            if list.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.hosts must not be empty when specified"
                )));
            }
            Some(list)
        }
    };

    let mode = match optional_str(obj, "mode", ctx)? {
        None | Some("collect_unreferenced") => RetireMode::CollectUnreferenced,
        Some("unpin_only") => RetireMode::UnpinOnly,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.mode: invalid value '{other}' (expected 'collect_unreferenced' or 'unpin_only')"
            )));
        }
    };

    let untrack_root = optional_bool(obj, "untrack_root", ctx)?.unwrap_or(true);
    let grace_period = parse_optional_duration(obj, "grace_period_ms", "grace_period_ns", ctx)?
        .unwrap_or(DurationNs::ZERO);
    if at.as_nanos().checked_add(grace_period.as_nanos()).is_none() {
        return Err(ConfigError::new(format!(
            "{ctx}: at + grace_period overflows u64 nanoseconds"
        )));
    }
    let remove_from_u_corpus = optional_bool(obj, "remove_from_u_corpus", ctx)?.unwrap_or(true);

    Ok(EditionRetirementSpec {
        at_ns: at.as_nanos(),
        edition,
        hosts,
        mode,
        untrack_root,
        grace_period_ns: grace_period.as_nanos(),
        remove_from_u_corpus,
    })
}

fn validate_quiet_edit_windows(
    workload: &WorkloadSpec,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<(), ConfigError> {
    let read_timeout_ns = windows.read_timeout.as_nanos();
    for (edit_idx, edit) in edits.iter().enumerate() {
        if edit.allow_concurrent_reads {
            continue;
        }
        let win_start = edit.at_ns;
        let win_end = edit.at_ns.saturating_add(edit.convergence_deadline_ns);

        for (req_idx, req) in workload.requests.iter().enumerate() {
            let req_active_end = req.at_ns.saturating_add(read_timeout_ns);
            if req.at_ns <= win_end && req_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.requests[{req_idx}] active window [{}ns, {req_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008 forbids unrelated concurrent reader traffic during edit windows; set edits[{edit_idx}].allow_concurrent_reads = true to override)",
                    req.at_ns
                )));
            }
        }
        if let Some(periodic) = &workload.periodic {
            let periodic_active_end = periodic.end_ns.saturating_add(read_timeout_ns);
            if periodic.start_ns <= win_end && periodic_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.periodic active window [{}ns, {periodic_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008; set allow_concurrent_reads = true to override)",
                    periodic.start_ns
                )));
            }
        }
        if let Some(random) = &workload.random
            && random.count > 0
        {
            let random_active_end = random.end_ns.saturating_add(read_timeout_ns);
            if random.start_ns <= win_end && random_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.random active window [{}ns, {random_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008; set allow_concurrent_reads = true to override)",
                    random.start_ns
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_direct_and_tor_profiles_and_resolves_cohorts() {
        let direct_json = r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_cohort": "broadband",
            "cohorts": {
                "broadband": { "preset": "home_broadband" },
                "fiber": { "preset": "institutional_fiber" },
                "nat_home": { "preset": "home_broadband", "reachability": "nat_restricted" }
            }
        }"#;
        let direct = LinkProfileConfig::parse_str(direct_json).expect("valid direct profile");
        let (p_bb, r_bb) = direct.resolve_cohort(None, None).expect("default cohort");
        assert_eq!(p_bb, NetworkProfile::home_broadband());
        assert_eq!(r_bb, ReachabilityMode::PublicDirect);

        let (_, r_nat) = direct
            .resolve_cohort(Some("nat_home"), None)
            .expect("nat cohort");
        assert_eq!(r_nat, ReachabilityMode::NatRestricted);

        let tor_json = r#"{
            "schema_version": 1,
            "name": "tor",
            "transport_mode": "tor",
            "default_link": { "preset": "home_broadband" },
            "tor_circuit": {
                "preset": "standard",
                "circuit_setup_delay_ms": 400,
                "base_rtt_ms": 250
            }
        }"#;
        let tor = LinkProfileConfig::parse_str(tor_json).expect("valid tor profile");
        let (p_tor, r_tor) = tor.resolve_cohort(None, None).expect("tor default");
        assert!(p_tor.can_dial_tor());
        assert!(!p_tor.can_dial_direct());
        assert_eq!(r_tor, ReachabilityMode::TorEnabled);
    }

    #[test]
    fn validates_windows_and_eligibility_boundary() {
        let windows = ScenarioWindows {
            warmup: DurationNs::from_millis(1_000),
            measurement: DurationNs::from_millis(10_000),
            read_timeout: DurationNs::from_millis(2_000),
        };
        assert!(!windows.is_read_eligible(999_999_999));
        assert!(windows.is_read_eligible(1_000_000_000));
        assert!(windows.is_read_eligible(9_000_000_000));
        assert!(!windows.is_read_eligible(9_000_000_001));
    }

    #[test]
    fn rejects_unknown_schema_version_and_unknown_fields() {
        let bad_ver = r#"{"schema_version": 99, "name": "direct", "transport_mode": "direct", "default_link": {"preset": "ideal"}}"#;
        assert!(LinkProfileConfig::parse_str(bad_ver).is_err());

        let unknown_key = r#"{"schema_version": 1, "name": "direct", "transport_mode": "direct", "default_link": {"preset": "ideal"}, "typo": true}"#;
        assert!(LinkProfileConfig::parse_str(unknown_key).is_err());
    }

    #[test]
    fn defaults_reader_initial_cache_to_root_only_and_supports_explicit_empty() {
        let base = r#"{
            "schema_version": 1,
            "name": "cache-default-check",
            "windows": { "warmup_ms": 0, "measurement_ms": 5000, "read_timeout_ms": 1000 },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
            "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
            "workload": { "requests": [{ "at_ms": 0, "reader_host": 1, "book": "T", "page": 1 }] }
        }"#;
        let parsed = ScenarioManifest::parse_str(base).expect("valid default scenario");
        assert_eq!(
            parsed.hosts.reader_initial_cache,
            ReaderInitialCache::RootOnly
        );

        let explicit_empty = r#"{
            "schema_version": 1,
            "name": "cache-empty-check",
            "windows": { "warmup_ms": 0, "measurement_ms": 5000, "read_timeout_ms": 1000 },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576, "reader_initial_cache": "empty" },
            "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
            "workload": { "requests": [{ "at_ms": 0, "reader_host": 1, "book": "T", "page": 1 }] }
        }"#;
        let parsed_empty =
            ScenarioManifest::parse_str(explicit_empty).expect("valid explicit empty scenario");
        assert_eq!(
            parsed_empty.hosts.reader_initial_cache,
            ReaderInitialCache::Empty
        );
    }

    #[test]
    fn periodic_workload_handles_full_u64_range_without_overflow() {
        let unbounded_full_range = r#"{
            "schema_version": 1,
            "name": "periodic-u64-max-unbounded",
            "windows": {
                "warmup_ns": 0,
                "measurement_ns": 18446744073709551615,
                "read_timeout_ns": 1000
            },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
            "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
            "workload": {
                "periodic": {
                    "interval_ns": 1,
                    "start_ns": 0,
                    "end_ns": 18446744073709551615
                }
            }
        }"#;
        let err = ScenarioManifest::parse_str(unbounded_full_range)
            .expect_err("unbounded full u64 periodic range must be rejected without overflowing");
        assert!(
            err.to_string().contains("18446744073709551616"),
            "expected exact u128 read count in error, got: {err}"
        );

        let bounded_full_range = r#"{
            "schema_version": 1,
            "name": "periodic-u64-max-bounded",
            "windows": {
                "warmup_ns": 0,
                "measurement_ns": 18446744073709551615,
                "read_timeout_ns": 1000
            },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
            "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }], "publisher_hosts": [0] },
            "workload": {
                "periodic": {
                    "interval_ns": 1,
                    "start_ns": 0,
                    "end_ns": 18446744073709551615,
                    "max_reads": 5
                }
            }
        }"#;
        let parsed = ScenarioManifest::parse_str(bounded_full_range)
            .expect("full u64 periodic range with small max_reads must parse cleanly");
        let periodic = parsed
            .workload
            .expect("workload present")
            .periodic
            .expect("periodic workload present");
        assert_eq!(periodic.start_ns, 0);
        assert_eq!(periodic.end_ns, u64::MAX);
        assert_eq!(periodic.interval_ns, 1);
        assert_eq!(periodic.max_reads, Some(5));
    }

    #[test]
    fn dag_and_collection_are_mutually_exclusive_and_stage2_blocks_parse_and_validate() {
        // 1. Both collection and dag -> rejected.
        let both = r#"{
            "schema_version": 1,
            "name": "both-datasets",
            "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "collection": { "books": [{ "title": "T", "page_count": 1, "page_bytes": 64 }] },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 4096 },
            "replication": { "k_target": 3 }
        }"#;
        assert!(ScenarioManifest::parse_str(both).is_err());

        // 2. Neither collection nor dag -> rejected.
        let neither = r#"{
            "schema_version": 1,
            "name": "no-dataset",
            "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "replication": { "k_target": 3 }
        }"#;
        assert!(ScenarioManifest::parse_str(neither).is_err());

        // 3. DAG without workload AND without Stage 2 blocks -> rejected.
        let no_work = r#"{
            "schema_version": 1,
            "name": "no-workload-no-stage2",
            "windows": { "warmup_ms": 0, "measurement_ms": 10000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 4096 }
        }"#;
        assert!(ScenarioManifest::parse_str(no_work).is_err());

        // 4. Full Stage 2 DAG manifest without workload succeeds and defaults
        //    reader_initial_cache to Empty when replication is active.
        let full_stage2 = r#"{
            "schema_version": 1,
            "name": "stage2-dag-full",
            "windows": { "warmup_ms": 5000, "measurement_ms": 60000 },
            "hosts": { "count": 10, "storage_budget_bytes": 10485760 },
            "dag": {
                "depth": 2,
                "fan_out": 4,
                "min_leaf_bytes": 4096,
                "max_leaf_bytes": 262144,
                "publish_mode": "keyed_envelope",
                "pin_published_roots": true,
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 3,
                "reconcile_interval_ms": 2000,
                "host_budgets": { "1": 20971520 },
                "warmup_convergence_ms": 5000
            },
            "sleep_outages": [
                {
                    "fraction_bps": 2000,
                    "sleep_at_ms": 8000,
                    "duration_ms": 4000,
                    "repeat_interval_ms": 10000,
                    "stagger_max_ms": 500
                }
            ],
            "edits": [
                {
                    "at_ms": 10000,
                    "convergence_deadline_ms": 10000,
                    "leaf_index": 3,
                    "mutation": "in_place"
                },
                {
                    "at_ms": 25000,
                    "convergence_deadline_ms": 10000,
                    "subtree_prefix": [0],
                    "mutation": "prepend_insert",
                    "insert_bytes": 128
                }
            ],
            "edition_retirements": [
                {
                    "at_ms": 38000,
                    "edition": 0,
                    "mode": "unpin_only",
                    "grace_period_ms": 2000
                }
            ],
            "departures": [
                {
                    "at_ms": 42000,
                    "repair_horizon_ms": 20000,
                    "fraction": 0.3,
                    "include_original_publisher": true
                }
            ]
        }"#;
        let parsed = ScenarioManifest::parse_str(full_stage2).expect("valid Stage 2 manifest");
        assert!(parsed.workload.is_none());
        assert_eq!(parsed.hosts.reader_initial_cache, ReaderInitialCache::Empty);
        assert_eq!(
            parsed.hosts.honest_hosts[1].storage_budget_bytes,
            20_971_520
        );
        let dag = parsed.dag().expect("dag dataset");
        assert_eq!(dag.leaf_count, 16);
        assert_eq!(dag.min_leaf_bytes, 4096);
        assert_eq!(dag.max_leaf_bytes, 262_144);
        assert_eq!(dag.publish_mode, FixturePublishMode::KeyedEnvelope);
        assert_eq!(parsed.edits.len(), 2);
        assert_eq!(parsed.edition_retirements.len(), 1);
        assert_eq!(parsed.edition_retirements[0].mode, RetireMode::UnpinOnly);
        assert_eq!(parsed.edition_retirements[0].grace_period_ns, 2_000_000_000);
        assert_eq!(parsed.departures.len(), 1);
        assert_eq!(
            parsed.departures[0].selection,
            HostSelectionSpec::Fraction {
                fraction_bps: 3000,
                include_original_publisher: true
            }
        );

        // 5. Quiet edit window rejects overlapping reader traffic unless explicitly overridden.
        let overlapping_read = r#"{
            "schema_version": 1,
            "name": "edit-overlap-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "workload": {
                "requests": [{ "at_ms": 7000, "reader_host": 1, "leaf_index": 1 }]
            }
        }"#;
        let err = ScenarioManifest::parse_str(overlapping_read)
            .expect_err("read inside quiet edit window must be rejected");
        assert!(err.to_string().contains("quiet edit window"));

        // 6. Retiring an edition before its edit timestamp is rejected.
        let early_retire = r#"{
            "schema_version": 1,
            "name": "early-retire",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 10000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "edition_retirements": [{ "at_ms": 9000, "edition": 1 }]
        }"#;
        assert!(ScenarioManifest::parse_str(early_retire).is_err());

        // 7. Committed calibrated dual.json loads and resolves all cohorts cleanly.
        let dual_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");
        let dual =
            LoadedLinkProfile::from_path(&dual_path).expect("load scenarios/profiles/dual.json");
        assert_eq!(dual.config.name, "dual");
        let (p_fiber, r_fiber) = dual.config.resolve_cohort(Some("fiber"), None).unwrap();
        assert!(p_fiber.can_dial_direct() && p_fiber.can_dial_tor());
        assert_eq!(r_fiber, ReachabilityMode::TorEnabled);
        let (p_dir, r_dir) = dual.config.resolve_cohort(Some("direct"), None).unwrap();
        assert!(p_dir.can_dial_direct() && !p_dir.can_dial_tor());
        assert_eq!(r_dir, ReachabilityMode::PublicDirect);
        let (p_nat, r_nat) = dual
            .config
            .resolve_cohort(Some("nat_broadband"), None)
            .unwrap();
        assert!(p_nat.can_dial_direct() && !p_nat.can_dial_tor());
        assert_eq!(r_nat, ReachabilityMode::NatRestricted);
        let (p_tor, r_tor) = dual.config.resolve_cohort(Some("tor"), None).unwrap();
        assert!(!p_tor.can_dial_direct() && p_tor.can_dial_tor());
        assert_eq!(r_tor, ReachabilityMode::TorEnabled);
    }

    #[test]
    fn rejects_edits_with_k_target_below_two_overlapping_edit_windows_and_in_flight_reads() {
        // 1. ADR 0008 Dimension 4 requires effective k_target >= 2 for edits.
        let edit_k1 = r#"{
            "schema_version": 1,
            "name": "edit-k1-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "replication": { "k_target": 1 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }]
        }"#;
        let err = ScenarioManifest::parse_str(edit_k1)
            .expect_err("edits with k_target = 1 must be rejected");
        assert!(err.to_string().contains("k_target >= 2"));

        // 2. Simultaneous and partially overlapping edit windows are rejected.
        let simultaneous_edits = r#"{
            "schema_version": 1,
            "name": "simultaneous-edits-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [
                { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 0 },
                { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 1 }
            ]
        }"#;
        let err = ScenarioManifest::parse_str(simultaneous_edits)
            .expect_err("simultaneous edits must be rejected");
        assert!(err.to_string().contains("overlaps preceding edit window"));

        let partial_overlap_edits = r#"{
            "schema_version": 1,
            "name": "overlap-edits-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [
                { "at_ms": 5000, "convergence_deadline_ms": 4000, "leaf_index": 0 },
                { "at_ms": 8000, "convergence_deadline_ms": 4000, "leaf_index": 1 }
            ]
        }"#;
        assert!(ScenarioManifest::parse_str(partial_overlap_edits).is_err());

        // 3. Quiet edit window rejects explicit, periodic, and random reads
        // whose read_timeout extends into [t_edit, t_edit + W_edit_max].
        let pre_window_request = r#"{
            "schema_version": 1,
            "name": "in-flight-request-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "workload": {
                "requests": [{ "at_ms": 4000, "reader_host": 1, "leaf_index": 1 }]
            }
        }"#;
        let err = ScenarioManifest::parse_str(pre_window_request)
            .expect_err("request active across t_edit must be rejected");
        assert!(err.to_string().contains("read_timeout"));

        let pre_window_periodic = r#"{
            "schema_version": 1,
            "name": "in-flight-periodic-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "workload": {
                "periodic": { "start_ms": 1000, "end_ms": 3500, "interval_ms": 500, "reader_hosts": [1] }
            }
        }"#;
        assert!(ScenarioManifest::parse_str(pre_window_periodic).is_err());

        let pre_window_random = r#"{
            "schema_version": 1,
            "name": "in-flight-random-reject",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "workload": {
                "random": { "start_ms": 1000, "end_ms": 3000, "count": 2, "reader_hosts": [1] }
            }
        }"#;
        assert!(ScenarioManifest::parse_str(pre_window_random).is_err());

        // Strictly cleared before t_edit (end + read_timeout < t_edit) is accepted.
        let cleared_before_edit = r#"{
            "schema_version": 1,
            "name": "cleared-before-edit-ok",
            "windows": { "warmup_ms": 1000, "measurement_ms": 20000, "read_timeout_ms": 2000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 4, "leaf_bytes": 4096 },
            "edits": [{ "at_ms": 5000, "convergence_deadline_ms": 5000, "leaf_index": 0 }],
            "workload": {
                "requests": [{ "at_ms": 2999, "reader_host": 1, "leaf_index": 1 }]
            }
        }"#;
        assert!(ScenarioManifest::parse_str(cleared_before_edit).is_ok());
    }

    #[test]
    fn dag_sharing_validates_explicit_and_parameterized_configs_and_rejects_invalid_shapes() {
        let wrap = |dag_body: &str| {
            format!(
                r#"{{
                    "schema_version": 1,
                    "name": "sharing-validation-check",
                    "windows": {{ "warmup_ms": 1000, "measurement_ms": 10000 }},
                    "hosts": {{ "count": 3, "storage_budget_bytes": 1048576 }},
                    "dag": {{ {dag_body} }},
                    "replication": {{ "enabled": false, "k_target": 2 }}
                }}"#
            )
        };

        // 1. Omitted or null sharing leaves tree default unchanged (None).
        let default_tree = ScenarioManifest::parse_str(&wrap(
            r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024"#,
        ))
        .expect("default tree parses");
        assert!(default_tree.dag().unwrap().sharing.is_none());

        let null_sharing = ScenarioManifest::parse_str(&wrap(
            r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024, "sharing": null"#,
        ))
        .expect("null sharing parses");
        assert!(null_sharing.dag().unwrap().sharing.is_none());

        // 2. Valid small explicit shared-leaf + shared-subtree fixture.
        let explicit_ok = ScenarioManifest::parse_str(&wrap(
            r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024,
               "publish_mode": "keyed",
               "sharing": {
                   "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }],
                   "shared_leaves": [{ "source": 0, "targets": [6] }],
                   "max_fan_in": 4
               }"#,
        ))
        .expect("valid explicit sharing parses");
        let sh = explicit_ok
            .dag()
            .unwrap()
            .sharing
            .as_ref()
            .expect("sharing present");
        assert!(!sh.uses_rng());
        assert_eq!(sh.shared_subtrees.len(), 1);
        assert_eq!(sh.shared_leaves.len(), 1);
        assert_eq!(sh.max_fan_in, 4);

        // 3. Valid highly shared parameterized ADR 0014 workload.
        let param_ok = ScenarioManifest::parse_str(&wrap(
            r#""depth": 3, "fan_out": 4, "leaf_count": 64, "min_leaf_bytes": 4096, "max_leaf_bytes": 16384,
               "publish_mode": "keyed_envelope",
               "sharing": {
                   "subtree_share_bps": 5000,
                   "subtree_depth": 2,
                   "leaf_share_bps": 5000,
                   "max_fan_in": 4
               }"#,
        ))
        .expect("valid parameterized sharing parses");
        let psh = param_ok
            .dag()
            .unwrap()
            .sharing
            .as_ref()
            .expect("param sharing present");
        assert!(psh.uses_rng());
        assert_eq!(psh.subtree_depth, Some(2));
        assert_eq!(psh.subtree_share_bps, 5000);
        assert_eq!(psh.leaf_share_bps, 5000);

        // 4. Exhaustive invalid sharing configurations must fail explicitly.
        let invalid_cases: &[(&str, &str)] = &[
            (
                "depth 0 sharing",
                r#""depth": 0, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000 }"#,
            ),
            (
                "depth 1 sharing",
                r#""depth": 1, "fan_out": 4, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [1] }] }"#,
            ),
            (
                "depth 2 subtree sharing",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0], "targets": [[1]] }] }"#,
            ),
            (
                "depth 2 parameterized subtree sharing",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000 }"#,
            ),
            (
                "empty sharing object",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": {}"#,
            ),
            (
                "unknown key in sharing",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "bogus": 1 }"#,
            ),
            (
                "max_fan_in below 2",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "max_fan_in": 1 }"#,
            ),
            (
                "max_fan_in above ceiling",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "max_fan_in": 65 }"#,
            ),
            (
                "leaf rule exceeds max_fan_in",
                r#""depth": 2, "fan_out": 3, "leaf_count": 9, "leaf_bytes": 1024, "sharing": { "max_fan_in": 2, "shared_leaves": [{ "source": 0, "targets": [3, 6] }] }"#,
            ),
            (
                "subtree rule exceeds max_fan_in",
                r#""depth": 3, "fan_out": 3, "leaf_count": 27, "leaf_bytes": 1024, "sharing": { "max_fan_in": 2, "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0], [2, 0]] }] }"#,
            ),
            (
                "empty leaf targets",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [] }] }"#,
            ),
            (
                "empty subtree targets",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [] }] }"#,
            ),
            (
                "same parent branch for leaf sharing",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [1] }] }"#,
            ),
            (
                "two leaf targets in same parent branch",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [2, 3] }] }"#,
            ),
            (
                "same parent branch for subtree sharing",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[0, 1]] }] }"#,
            ),
            (
                "duplicate leaf source across rules",
                r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [3] }, { "source": 0, "targets": [6] }] }"#,
            ),
            (
                "duplicate leaf target across rules",
                r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [6] }, { "source": 3, "targets": [6] }] }"#,
            ),
            (
                "chained leaf alias",
                r#""depth": 2, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_leaves": [{ "source": 0, "targets": [3] }, { "source": 3, "targets": [6] }] }"#,
            ),
            (
                "chained subtree alias",
                r#""depth": 3, "fan_out": 3, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0]] }, { "source": [1, 0], "targets": [[2, 0]] }] }"#,
            ),
            (
                "partial subtree span mismatch",
                r#""depth": 3, "fan_out": 2, "leaf_count": 5, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0]] }] }"#,
            ),
            (
                "mismatched subtree target depth",
                r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 0], "targets": [[1, 0, 0]] }] }"#,
            ),
            (
                "root-level depth-1 subtree prefix",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0], "targets": [[1]] }] }"#,
            ),
            (
                "nested subtree target inside target",
                r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }, { "source": [0, 0, 0], "targets": [[1, 0, 1]] }] }"#,
            ),
            (
                "subtree source inside subtree target",
                r#""depth": 4, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }, { "source": [1, 0, 0], "targets": [[1, 1, 0]] }] }"#,
            ),
            (
                "leaf target inside subtree target",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }], "shared_leaves": [{ "source": 0, "targets": [4] }] }"#,
            ),
            (
                "leaf source inside subtree target",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "shared_subtrees": [{ "source": [0, 1], "targets": [[1, 0]] }], "shared_leaves": [{ "source": 4, "targets": [6] }] }"#,
            ),
            (
                "leaf_share_bps above 10000",
                r#""depth": 2, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 10001 }"#,
            ),
            (
                "subtree_share_bps above 10000",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 10001 }"#,
            ),
            (
                "subtree_depth without subtree_share_bps",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000, "subtree_depth": 2 }"#,
            ),
            (
                "subtree_depth out of bounds",
                r#""depth": 3, "fan_out": 2, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000, "subtree_depth": 1 }"#,
            ),
            (
                "parameterized subtree sharing with only 1 parent having full subtrees",
                r#""depth": 3, "fan_out": 2, "leaf_count": 5, "leaf_bytes": 1024, "sharing": { "subtree_share_bps": 5000 }"#,
            ),
            (
                "parameterized leaf sharing with only 1 parent branch",
                r#""depth": 2, "fan_out": 4, "leaf_count": 4, "leaf_bytes": 1024, "sharing": { "leaf_share_bps": 5000 }"#,
            ),
            (
                "combined parameterized subtree + leaf sharing leaving < 2 guaranteed leaf parents",
                r#""depth": 3, "fan_out": 2, "leaf_count": 8, "leaf_bytes": 1024,
                   "sharing": {
                       "shared_leaves": [
                           { "source": 0, "targets": [6] },
                           { "source": 1, "targets": [7] }
                       ],
                       "subtree_share_bps": 5000,
                       "leaf_share_bps": 5000
                   }"#,
            ),
            (
                "public mode explicit leaf sharing collapsing two canonical branches",
                r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
                   "publish_mode": "public",
                   "sharing": {
                       "shared_leaves": [
                           { "source": 0, "targets": [2] },
                           { "source": 1, "targets": [3] }
                       ]
                   }"#,
            ),
            (
                "public mode mixed subtree + leaf sharing collapsing branches above max_fan_in",
                r#""depth": 4, "fan_out": 2, "leaf_count": 16, "leaf_bytes": 1024,
                   "publish_mode": "public",
                   "sharing": {
                       "max_fan_in": 2,
                       "shared_subtrees": [{ "source": [0, 0, 0], "targets": [[1, 0, 0]] }],
                       "shared_leaves": [
                           { "source": 0, "targets": [4] },
                           { "source": 1, "targets": [5] }
                       ]
                   }"#,
            ),
            (
                "public mode parameterized leaf sharing with no non-collapsing pair",
                r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
                   "publish_mode": "public",
                   "sharing": {
                       "shared_leaves": [{ "source": 0, "targets": [2] }],
                       "leaf_share_bps": 5000
                   }"#,
            ),
            (
                "public mode short 1-byte leaf payloads cannot satisfy 729 leaf parents under max_fan_in 2",
                r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
                   "publish_mode": "public",
                   "sharing": {
                       "leaf_share_bps": 5000,
                       "max_fan_in": 2
                   }"#,
            ),
        ];

        for (label, dag_body) in invalid_cases {
            assert!(
                ScenarioManifest::parse_str(&wrap(dag_body)).is_err(),
                "expected invalid sharing config '{label}' to fail explicitly"
            );
        }

        // The same short 1-byte payload shape IS valid in `keyed` mode (every
        // canonical leaf receives a distinct random ObjectKey and Cid) and in
        // unshared `public` mode (where sharing invariants are opt-in).
        assert!(
            ScenarioManifest::parse_str(&wrap(
                r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
                   "publish_mode": "keyed",
                   "sharing": {
                       "leaf_share_bps": 5000,
                       "max_fan_in": 2
                   }"#,
            ))
            .is_ok()
        );
        assert!(
            ScenarioManifest::parse_str(&wrap(
                r#""depth": 7, "fan_out": 3, "leaf_bytes": 1,
                   "publish_mode": "public""#,
            ))
            .is_ok()
        );

        // The same pure-leaf diamond IS valid in `keyed` mode because each
        // canonical branch receives a distinct random ObjectKey and Cid.
        assert!(
            ScenarioManifest::parse_str(&wrap(
                r#""depth": 2, "fan_out": 2, "leaf_count": 4, "leaf_bytes": 1024,
                   "publish_mode": "keyed",
                   "sharing": {
                       "shared_leaves": [
                           { "source": 0, "targets": [2] },
                           { "source": 1, "targets": [3] }
                       ]
                   }"#,
            ))
            .is_ok()
        );
    }

    #[test]
    fn parses_resolves_and_validates_per_cohort_link_overrides() {
        let manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "cohort-override-test",
                "windows": { "warmup_ms": 1000, "measurement_ms": 5000 },
                "hosts": {
                    "count": 4,
                    "storage_budget_bytes": 1048576,
                    "cohorts": [
                        {
                            "cohort": "fiber",
                            "count": 1
                        },
                        {
                            "cohort": "mobile",
                            "count": 2,
                            "max_jitter_ms": 180,
                            "drop_rate_bps": 450,
                            "mid_stream_drop_rate_ppm": 25000
                        },
                        {
                            "cohort": "broadband",
                            "count": 1,
                            "max_jitter_ns": 12500000,
                            "drop_rate_ppm": 5000,
                            "mid_stream_drop_rate_bps": 75
                        }
                    ]
                },
                "dag": { "depth": 2, "fan_out": 2, "leaf_bytes": 512 },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("valid cohort overrides");

        assert_eq!(
            manifest.hosts.honest_hosts[0].link_overrides,
            CohortLinkOverrides::default()
        );
        assert_eq!(
            manifest.hosts.honest_hosts[1].link_overrides,
            CohortLinkOverrides {
                max_jitter: Some(DurationNs::from_millis(180)),
                drop_rate: Some(DropRate::from_basis_points(450)),
                mid_stream_drop_rate: Some(DropRate::from_ppm(25_000)),
            }
        );
        assert_eq!(
            manifest.hosts.honest_hosts[2].link_overrides,
            manifest.hosts.honest_hosts[1].link_overrides
        );
        assert_eq!(
            manifest.hosts.honest_hosts[3].link_overrides,
            CohortLinkOverrides {
                max_jitter: Some(DurationNs::from_nanos(12_500_000)),
                drop_rate: Some(DropRate::from_ppm(5_000)),
                mid_stream_drop_rate: Some(DropRate::from_basis_points(75)),
            }
        );

        let direct = LoadedLinkProfile::from_path(Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scenarios/profiles/direct.json"
        )))
        .expect("direct profile");
        let tor = LoadedLinkProfile::from_path(Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scenarios/profiles/tor.json"
        )))
        .expect("tor profile");
        let dual = LoadedLinkProfile::from_path(Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scenarios/profiles/dual.json"
        )))
        .expect("dual profile");

        manifest.validate_against_profile(&direct.config).unwrap();
        manifest.validate_against_profile(&tor.config).unwrap();
        manifest.validate_against_profile(&dual.config).unwrap();

        // Omitting overrides yields identical resolved profile.
        let (base_fiber, base_reach) = direct.config.resolve_cohort(Some("fiber"), None).unwrap();
        let (ov_fiber, ov_reach) = direct
            .config
            .resolve_cohort_with_overrides(
                Some("fiber"),
                None,
                &manifest.hosts.honest_hosts[0].link_overrides,
            )
            .unwrap();
        assert_eq!(ov_fiber, base_fiber);
        assert_eq!(ov_reach, base_reach);

        // Mobile overrides alter only jitter/drop fields while preserving link bandwidth, RTT, and Tor circuit.
        let (base_mobile_tor, _) = tor.config.resolve_cohort(Some("mobile"), None).unwrap();
        let (ov_mobile_tor, ov_mobile_reach) = tor
            .config
            .resolve_cohort_with_overrides(
                Some("mobile"),
                None,
                &manifest.hosts.honest_hosts[1].link_overrides,
            )
            .unwrap();
        assert_eq!(ov_mobile_reach, ReachabilityMode::TorEnabled);
        match (base_mobile_tor, ov_mobile_tor) {
            (
                NetworkProfile::Tor {
                    access_link: base_link,
                    circuit: base_circuit,
                },
                NetworkProfile::Tor {
                    access_link: ov_link,
                    circuit: ov_circuit,
                },
            ) => {
                assert_eq!(ov_circuit, base_circuit);
                assert_eq!(ov_link.downlink_bps, base_link.downlink_bps);
                assert_eq!(ov_link.uplink_bps, base_link.uplink_bps);
                assert_eq!(ov_link.base_rtt, base_link.base_rtt);
                assert_eq!(ov_link.max_jitter, DurationNs::from_millis(180));
                assert_eq!(ov_link.drop_rate, DropRate::from_basis_points(450));
                assert_eq!(ov_link.mid_stream_drop_rate, DropRate::from_ppm(25_000));
            }
            other => panic!("expected Tor profiles, got {other:?}"),
        }

        // Invalid override combinations and out-of-range rates are rejected.
        let wrap_cohort = |extra_fields: &str| {
            format!(
                r#"{{
                    "schema_version": 1,
                    "name": "bad-cohort-override",
                    "windows": {{ "warmup_ms": 1000, "measurement_ms": 5000 }},
                    "hosts": {{
                        "count": 2,
                        "storage_budget_bytes": 1048576,
                        "cohorts": [{{ "cohort": "mobile", "count": 2, {extra_fields} }}]
                    }},
                    "dag": {{ "depth": 2, "fan_out": 2, "leaf_bytes": 512 }},
                    "replication": {{ "enabled": false, "k_target": 2 }}
                }}"#
            )
        };
        for bad in [
            r#""max_jitter_ms": 10, "max_jitter_ns": 1000"#,
            r#""drop_rate_bps": 10, "drop_rate_ppm": 100"#,
            r#""mid_stream_drop_rate_bps": 10, "mid_stream_drop_rate_ppm": 100"#,
            r#""drop_rate_bps": 10001"#,
            r#""drop_rate_ppm": 1000001"#,
            r#""mid_stream_drop_rate_bps": 10001"#,
            r#""mid_stream_drop_rate_ppm": 1000001"#,
            r#""max_jitter_ms": 18446744073709551615"#,
            r#""drop_rate_bps": -1"#,
        ] {
            assert!(
                ScenarioManifest::parse_str(&wrap_cohort(bad)).is_err(),
                "expected invalid cohort override '{bad}' to be rejected"
            );
        }
    }
}
