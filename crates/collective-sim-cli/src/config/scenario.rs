//! Core scenario manifest types (`ScenarioManifest`, `LoadedScenario`,
//! `ScenarioWindows`, Stage 1 `CollectionSpec`, `DatasetSpec`), top-level
//! manifest parsing, and cross-profile validation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use collective_host::DEFAULT_REPLICATION_K_TARGET;
use collective_object::CompressionCodec;
use collective_runtime::DurationNs;
use collective_sim::{TieBreakingMode, TraceMode};

use crate::json::JsonValue;

use super::dag::{DagSpec, parse_dag};
use super::hosts::{
    HostilePeerGroupSpec, HostsSpec, ReaderInitialCache, parse_hostile_peers, parse_hosts,
};
use super::profile::LinkProfileConfig;
use super::stage2::{
    DepartureEventSpec, EditEventSpec, EditionRetirementSpec, ReplicationScheduleSpec,
    SleepOutageSpec, parse_departures, parse_edition_retirements, parse_edits, parse_replication,
    parse_sleep_outages, validate_quiet_edit_windows,
};
use super::workload::{ReadTarget, WorkloadSpec, parse_workload};
use super::{
    ConfigError, SUPPORTED_SCHEMA_VERSION, optional_bool, optional_str, optional_string_list,
    optional_u64, optional_unique_u64_list, optional_usize, parse_host_index_list,
    parse_optional_duration, parse_required_duration, reject_unknown_keys, require_array,
    require_field, require_non_empty_str, require_object, require_u64, sha256_hex,
};

const DEFAULT_PAGE_BYTES: usize = 4096;
const MAX_PAGES_PER_BOOK: u64 = 10_000;
const DEFAULT_STAGE2_READ_TIMEOUT_SECS: u64 = 45;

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

/// Versioned (`schema_version: 1`) simulation scenario manifest.
///
/// JSON requires `name`, `hosts`, `windows`, and exactly one top-level
/// `collection` or `dag` (not a `dataset` wrapper). `workload` is required
/// unless the manifest includes `replication` or a nonempty Stage 2 schedule.
/// `windows` expresses `warmup`, `measurement`, and `read_timeout` in `_ms`
/// or `_ns`; the read timeout must fit inside the measurement window.
/// Both honest and hostile host cohorts must resolve in every selected profile.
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
