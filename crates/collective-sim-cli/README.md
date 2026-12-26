# collective-sim-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`, `collective-host`,
  `collective-sim`

## Responsibility

`collective-sim-cli` is Collective's simulation composition root and scorecard
command-line binary, as specified in
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md), and
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).

Under ADR 0007's zero-sibling-`implementation` rule, `collective-host` and
`collective-sim` compile independently against `contract` and `kit` crates.
`collective-sim-cli` wires real schema-agnostic `collective-host::Host`
instances into `collective-sim::Simulator` capabilities (`Clock`, `RngSource`,
`TaskGroup`, `SimPeerTransport`, `SimLocalStore`), owns the internal Stage 1
library workload fixture (`src/fixture.rs`) and generic Stage 2 synthetic
`DagNode` Merkle DAG generator (`src/dag_workload.rs`, supporting unshared
trees by default plus bounded opt-in shared-leaf and shared-subtree DAG
diamonds for
[ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)) layered on
top of `collective-host`'s generic Merkle DAG APIs, loads versioned JSON
scenario manifests and network link profiles (`direct`, `tor`, and mixed
`dual`) (`src/config/`), drives Stage 2 lifecycles (`replication`,
`departures`, `sleep_outages`, `edits`, `edition_retirements`) with zero-timer
continuous durable-storage sampling, per-occurrence Merkle-path survival
verification, and per-`OperationId` control-vs.-payload wire telemetry
(`src/stage2/`), runs deterministic multi-seed evaluations and multi-profile
ADR 0008 suite tiers (`smoke`, `full`, and `holdout` with bounded `--jobs`
parallelism in `src/suite.rs`), computes ADR 0008 Dimension 1 (Opening Speed),
Dimension 2 (Durability), Dimension 3 (Hosting Cost), and Dimension 4 (Edit
Cost) scorecard metrics (`src/scorecard/`), enforces zero-tolerance safety
invariants, compares Dimensions 1–4 with deterministic paired bootstrap CIs and
Full ADR Wilcoxon/practical-effect checks, and emits canonical sorted-key JSON.

`collective-sim-cli` never depends on `runtime = "io"` or
`runtime = "isolated"` `implementation` crates (`collective-tokio`,
`collective-http`, `collective-storage-fs`, `collective-tor`, or
`collective-mount`).

## Internal module layout

- `src/main.rs` / `src/cli.rs` — Binary entrypoint, CLI flag parsing, seed
  range expansion, command dispatch, and usage text for `run`, `smoke`, `full`,
  `holdout`, `compare`, `record`, and `history`.
- `src/milestone/` — ADR 0008 milestone snapshot recording (`record`) and
  deterministic `scorecard/HISTORY.md` progression ledger generation (`history`):
  - `src/milestone/mod.rs` — Public data models (`MilestoneRecord`,
    `MilestoneUnit`, `MeasurementState`, `SeriesIdentity`, `TransitionKind`),
    suite/ID validators, and deterministic `definition_id`/`rebaseline_id`
    helpers.
  - `src/milestone/schema.rs` — Canonical sorted-key JSON serialization and
    strict validation for milestone records plus forward-compatible
    `HistoryThresholds` loading.
  - `src/milestone/record.rs` — `record_milestone` baseline/threshold
    validation, safety-invariant summarization, and compatible `--previous`
    delta computation (median diffs and paired ChaCha20 bootstrap CIs).
  - `src/milestone/history.rs` — Chronological record loading, strict series
    segmentation across unit/definition/amendment/re-baseline/provenance
    boundaries, `markdownlint-cli2`-clean `HISTORY.md` rendering, and `--check`
    drift verification.
  - `src/milestone/tests.rs` — Extracted unit tests for `src/milestone/`.
- `src/config/` — Versioned (`schema_version: 1`) scenario manifest and link
  profile loading, validation, and SHA-256 provenance hashing:
  - `src/config/mod.rs` — `ConfigError`, `SUPPORTED_SCHEMA_VERSION`,
    `sha256_hex`, shared JSON parsing/validation primitives, and facade
    re-exports.
  - `src/config/profile.rs` — `LinkProfileConfig`, `LoadedLinkProfile`,
    `CohortLinkSpec`, `CohortLinkOverrides`, Tor circuit parsing, and cohort
    resolution.
  - `src/config/hosts.rs` — Honest host cluster configuration (`HostsSpec`,
    `HonestHostSpec`, cache/retry/peer-order policies) and adversarial
    `HostilePeerGroupSpec` parsing.
  - `src/config/workload.rs` — Reader workload schedules (`WorkloadSpec`,
    explicit requests, periodic, and seeded-random generators).
  - `src/config/scenario.rs` — `ScenarioManifest`, `LoadedScenario`,
    `ScenarioWindows`, Stage 1 `CollectionSpec`, `DatasetSpec`, top-level
    manifest parsing, and cross-profile validation.
  - `src/config/dag.rs` — Stage 2 synthetic `DagSpec`, opt-in bounded
    `DagSharingSpec` (`SharedLeafRule`, `SharedSubtreeRule`), prefix/range
    helpers, and `public`-mode sharing invariant validation.
  - `src/config/stage2.rs` — Stage 2 lifecycle specs and parsers
    (`ReplicationScheduleSpec`, `HostSelectionSpec`, `DepartureEventSpec`,
    `SleepOutageSpec`, `EditEventSpec`, `EditionRetirementSpec`) and quiet
    edit window validation.
  - `src/config/tests.rs` — Extracted unit tests for `src/config/`.
- `src/fixture.rs` / `src/fixture_tests.rs` — Internal Stage 1 library workload
  fixture (`Collection` -> `Book` -> `Page`) and its unit tests.
- `src/dag_workload.rs` — Generic Stage 2 synthetic `DagNode` Merkle DAG
  generator (unshared trees and opt-in bounded DAG diamonds).
- `src/stage2/` — Zero-timer continuous durable-storage sampling, logical
  `U_corpus` vs. physical CID accounting, Merkle-path survival verification,
  exact post-departure placement search, and Stage 2 lifecycle telemetry:
  - `src/stage2/mod.rs` — Public telemetry data models (`WireByteSplit`,
    `DurableStorageTimeline`, `DepartureRepairTelemetry`,
    `EditWindowTelemetry`, `EditionRetirementTelemetry`,
    `SeedStage2Telemetry`), piecewise-constant storage integration, and facade
    re-exports.
  - `src/stage2/observer.rs` — Live zero-timer observer (`Stage2Observer`,
    `WeakStage2Observer`, `Stage2ObserverState`), active edition state
    (`LogicalLeafEntry`, `ActiveEdition`), and `SamplingLocalStore` wrapper.
  - `src/stage2/survival.rs` — Flushed-durable object verification,
    per-occurrence Merkle-path survival evaluation, post-departure replica
    recovery replay, and retirement orphan folding/reconciliation.
  - `src/stage2/placement.rs` — Bounded exact post-departure redundancy
    placement solver (`DepartureWaveError`, `PlacementSearchError`,
    `max_achievable_redundancy_with_budget`) and mandatory durable-pin capacity
    accounting.
  - `src/stage2/tests.rs` — Extracted unit tests for `src/stage2/`.
- `src/runner/` — Composition root wiring `collective-host::Host` instances
  into `collective-sim::Simulator` capabilities and executing seeds:
  - `src/runner/mod.rs` — Runner public boundary (`RunError`, `run_scenario`,
    `run_scenario_with_jobs`, `run_single_seed`), host wiring, initial seeding,
    simulation stepping loop, and end-of-run safety-invariant verification.
  - `src/runner/wire.rs` — Zero-perturbation per-read-attempt `PeerTransport`
    wire attribution (`ActiveWireCounterGuard`, `WithWireCounter`,
    `AttemptScopedTransport`).
  - `src/runner/workload.rs` — Initial dataset publishing, collection fixture
    builder, deterministic reader workload scheduling, read target execution,
    and `OpeningSpeedAccumulator`.
  - `src/runner/lifecycle.rs` — Stage 2 lifecycle event scheduling and helpers:
    sleep/wake outages, permanent departures and repair horizons,
    quiet-background DAG edits (with runner-boundary no-op rejection), and
    edition retirements.
  - `src/runner/tests/` — Extracted runner unit and composition test suites
    split by domain (`opening_speed_and_wire.rs`, `departures.rs`,
    `durability.rs`, `edits.rs`, `hosting_and_retirements.rs`, `shared_dag.rs`).
- `src/suite.rs` — Multi-scenario, multi-profile `smoke`, `full`, and `holdout`
  suite orchestration, holdout isolation guards, duplicate-seed trace checks,
  and bounded `--jobs` parallel execution.
- `src/scorecard/` — ADR 0008 exact-integer scorecard aggregation, canonical
  JSON output, and summary rendering:
  - `src/scorecard/mod.rs` — Schema/unit constants, `ScorecardError`,
    `ScorecardProvenance`, `SeedRunResult`, `ScorecardReport`,
    `SeedSafetyInvariants`, and facade re-exports.
  - `src/scorecard/summaries.rs` — Exact nearest-rank integer percentiles, unit
    conversions, and across-seed latency/ratio/duration/scalar summary types.
  - `src/scorecard/opening_speed.rs` — Dimension 1 (Opening Speed) per-seed
    scoring and canonical JSON serialization.
  - `src/scorecard/durability.rs` — Dimension 2 (Durability) per-seed scoring
    and `DurabilityReport` aggregation.
  - `src/scorecard/hosting_cost.rs` — Dimension 3 (Hosting Cost) per-seed
    scoring, `EditionRetirementDiagnosticsReport`, and `HostingCostReport`.
  - `src/scorecard/edit_cost.rs` — Dimension 4 (Edit Cost) per-seed scoring and
    `EditCostReport` aggregation.
  - `src/scorecard/suite_report.rs` — `SuiteProvenance`, `SuiteProfileEntry`,
    `SuiteScorecardReport`, `DuplicateSeedTraceCheck`, provenance hashing, and
    safety-invariant JSON assembly.
  - `src/scorecard/render.rs` — Human-readable terminal summary rendering and
    formatting helpers.
  - `src/scorecard/tests.rs` — Extracted unit tests for `src/scorecard/`.
- `src/compare/` — ADR 0008 Dimensions 1–4 scorecard comparison, provenance/unit/
  floor enforcement, paired bootstrap CIs, Wilcoxon/sign tests, and Markdown
  diffing:
  - `src/compare/mod.rs` — Public constants (`DEFAULT_BOOTSTRAP_*`,
    `ALL_DIMENSIONS`, `ALLOWED_PROFILES`, `ALLOWED_SUITES`,
    `REQUIRED_*_METRICS`), core enums/types (`CompareError`, `MetricDirection`,
    `MetricUnit`, `RawMetricKind`, `DimensionStatus`, `DimensionRolloutSpec`,
    `SafetyInvariantThresholds`, `MetricStatus`), canonical ordering helpers,
    and facade re-exports.
  - `src/compare/exact.rs` — Exact arbitrary-precision integer/rational
    arithmetic (`BigUint`, `ExactNonNegRational`, `DecimalBound`,
    `ExactPairedDelta`, `u256`/`u512` helpers, `build_exact_paired_deltas`, and
    `exact_baseline_median`).
  - `src/compare/thresholds.rs` — Shared `THRESHOLD_ROOT_ALLOWED_KEYS` /
    `METRIC_THRESHOLD_ALLOWED_KEYS`, canonical metric specs
    (`known_metric_spec`), `MetricThreshold`, `ThresholdsConfig`, and
    per-suite/per-profile coverage validation.
  - `src/compare/report_parser.rs` — Canonical scorecard report data models
    (`ParsedProvenance`, `ParsedSafetyInvariants`, `ParsedMetricData`,
    `ParsedScorecardReport`) and raw per-seed metric parsing.
  - `src/compare/report_validators.rs` — Per-dimension consistency validators
    (`validate_durability_flags`, `validate_hosting_cost_consistency`,
    `validate_edit_cost_flags`, `validate_traffic_subfields`).
  - `src/compare/json_helpers.rs` — Shared strict JSON extraction, schema-key,
    and per-seed array/pair validation helpers.
  - `src/compare/stats.rs` — `PairedDeltaSummary`, `StatisticalClassification`,
    `WilcoxonTestResult`, `SignTestResult`, `PairedStatisticalChecks`, exact
    Wilcoxon/sign tests, and deterministic ChaCha20 95% bootstrap CIs.
  - `src/compare/engine.rs` — `CompareOptions`, `ComparisonReport` data types,
    `compare_scorecards`, scenario/profile coverage enforcement, provenance
    mismatch detection, and zero-tolerance safety-invariant evaluation.
  - `src/compare/render.rs` — `ComparisonReport::render_markdown`,
    `collect_failure_messages`, `to_json`, `to_canonical_json`, and display /
    breach formatting helpers.
  - `src/compare/tests/` — Extracted comparison unit tests split by domain
    (`fixtures.rs`, `stage1_invariants.rs`, `stage2_coverage.rs`,
    `statistics_and_exact.rs`, `multi_suite.rs`).
- `src/json.rs` — RFC 8259 JSON parser and deterministic sorted-key canonical
  UTF-8 serializer preserving exact `u64`/`u128` counters.
- `tests/sim_cli_e2e/` — Multi-file `sim_cli_e2e` integration test binary:
  - `tests/sim_cli_e2e/main.rs` — Integration test binary root and submodule
    declarations.
  - `tests/sim_cli_e2e/harness.rs` — Shared CLI execution, temporary directory,
    SHA-256, canonical sorted-key `TestJson` parser, committed-file discovery,
    and link-profile fixture helpers.
  - `tests/sim_cli_e2e/stage1_library.rs` — Stage 1 Oak/Pine wire-byte fixture
    helpers and core library/CLI end-to-end tests.
  - `tests/sim_cli_e2e/smoke_and_compare.rs` — Committed Stage 2 scorecard
    artifact verification, compare failure diagnostics, and `compare` CLI
    enforcement tests.
  - `tests/sim_cli_e2e/stage2_dag.rs` — Stage 2 synthetic generic-DAG
    dual-profile determinism, durability/hosting-cost, edit-cost/Dimensions 1–4
    `compare`, and shared-DAG determinism/validation tests.
  - `tests/sim_cli_e2e/committed_scenarios.rs` — Committed Full ADR, Stage 2
    smoke, and Holdout manifest validation, isolation, and determinism tests.
- `tests/stage2_suites_e2e.rs` — Synthetic end-to-end integration tests for
  Stage 2 suite subcommands, `--jobs` parallelism, per-cohort link overrides,
  and matched tight-budget edition-retirement diagnostics.
- `tests/shard_replication_sim.rs` — Multi-host deterministic simulation tests
  (direct and Tor profiles) verifying ADR 0014 cross-host multi-page shard
  pulls, control-vs-payload wire telemetry splits (`is_control_operation` /
  `is_payload_operation`), bit-identical trace replay, zero duplicate wire
  transfer of shared DAG-diamond objects across overlapping shards,
  post-departure full-copy shard recovery, crash-restart durable advertisement
  safety, safe release keeping overlapping replicas intact, and unchanged
  whole-DAG Stage 2 defaults.

## Usage

### Run one scenario and profile

```sh
collective-sim-cli run \
  --scenario <scenario.json> \
  --profile <profile.json> \
  --seeds <seed1,seed2,...> \
  [--jobs <n>] \
  [--output <scorecard.json>] \
  [--seed-set-id <id>]
```

- `--scenario <path>` — path to a versioned (`schema_version: 1`) scenario
  manifest JSON file declaring honest host count and cohorts (with optional
  per-cohort access-link overrides `max_jitter_{ms,ns}`, `drop_rate_{bps,ppm}`,
  and `mid_stream_drop_rate_{bps,ppm}` applied on top of the resolved link
  profile without mutating locked files under `scenarios/profiles/`), dataset
  parameters (`collection` or `dag`), reader workload schedules, Stage 2
  lifecycles, hostile peer behaviors, read timeout deadline (`T_read_max`),
  and warmup/measurement windows.
- `--profile <path>` — path to a versioned (`schema_version: 1`) link profile
  JSON file configuring `direct`, `tor`, or `dual` access-link and 6-hop Tor
  circuit parameters per cohort.
- `--seeds <list>` — comma-separated list of unique unsigned 64-bit integer
  seeds (supporting inclusive ranges such as `1000..=1004`).
- `--jobs <n>` — optional bounded worker-thread count (`1..=256`, default `1`)
  executing independent seeds in parallel while reassembling canonical sorted
  output bit-for-bit identically to `--jobs 1`.
- `--output <json>` — optional output path for ADR 0008 canonical sorted-key
  UTF-8 JSON containing provenance SHA-256 hashes, per-seed trace fingerprints,
  raw integer counters, across-seed `median`/`p25`/`p75`/`worst` summaries, and
  safety-invariant results.
- `--seed-set-id <id>` — optional provenance label identifying the seed set.

### Run the PR smoke suite

```sh
collective-sim-cli smoke \
  [--scenarios-dir scenarios/smoke] \
  [--profiles-dir scenarios/profiles] \
  [--scenario <name>]... \
  [--seeds <list>] \
  [--seed-set-id <id>] \
  [--jobs <n>] \
  [--output <candidate.json>]
```

Discovers `*.json` manifests under `--scenarios-dir` (strictly scoped to smoke
scenarios and refusing holdout directories, symlinked directory/file aliases
resolving to holdout paths before opening manifests, or `"suite": "holdout"`
manifests), optionally filters to one or more repeatable `--scenario <name>`
manifest names (failing cleanly if any requested name is absent), executes each
across `direct.json` and `tor.json` from `--profiles-dir` on paired seeds
(defaulting to manifest `seeds` or `1000..=1004`, `suite = "pr_smoke"`),
verifies duplicate-seed trace repeatability on every declared seed, and emits
one canonical sorted-key JSON report bit-identical across `--jobs 1` and
`--jobs > 1`.

### Run the Full ADR suite

```sh
collective-sim-cli full \
  [--scenarios-dir scenarios/full] \
  [--profiles-dir scenarios/profiles] \
  [--scenario <name>]... \
  [--seeds <list>] \
  [--seed-set-id <id>] \
  [--jobs <n>] \
  [--output <candidate.json>]
```

Discovers `*.json` manifests under `--scenarios-dir` (default `scenarios/full`,
refusing holdout directories, symlinked holdout aliases before opening
manifests, and `"suite": "holdout"` manifests), supports repeatable
`--scenario <name>` filtering and `--jobs <n>` worker-thread parallelism, and
executes each selected scenario separately across `direct.json`, `tor.json`,
and `dual.json` with default seeds `10000..=10019`, `suite = "full_adr"`,
`seed_set_id = "full-adr-v1"`, and full per-seed `duplicate_seed_trace_check`
coverage compatible with `compare`.

### Run the Holdout suite

```sh
collective-sim-cli holdout \
  [--scenarios-dir scenarios/holdout] \
  [--profiles-dir scenarios/profiles] \
  [--scenario <name>]... \
  [--seeds <list>] \
  [--extra-seeds <list>] \
  [--seed-set-id <id>] \
  [--jobs <n>] \
  [--output <candidate.json>]
```

Discovers `*.json` manifests under `--scenarios-dir` (default
`scenarios/holdout`), supports repeatable `--scenario <name>` filtering and
`--jobs <n>` parallelism, and executes each selected scenario separately across
`direct.json`, `tor.json`, and `dual.json` with default seeds `90000..=90019`,
`suite = "holdout"`, `seed_set_id = "holdout-v1"`, and full per-seed
`duplicate_seed_trace_check` coverage. Passing `--extra-seeds <list>` validates
and appends CI-injected unseen seeds (deduplicated against base seeds) without
mutating committed manifests. All resolved holdout seeds (from manifests,
`--seeds`, and `--extra-seeds`) are validated to stay strictly disjoint from
ADR 0008's reserved PR smoke (`1000..=1099`) and Full ADR (`10000..=10999`)
tuning ranges.

### Compare a candidate scorecard against a baseline

```sh
collective-sim-cli compare \
  --baseline scorecard/baselines/smoke.json \
  --candidate <candidate.json> \
  --thresholds scorecard/thresholds.json \
  [--markdown-out <summary.md>] \
  [--json-out <comparison.json>] \
  [--allow-rebaseline-audit]
```

Verifies exact provenance compatibility (`simulator_version`, `suite`,
`scenario_manifest_sha256`, `link_profile_sha256`, `seed_set_id`, and `seeds`
unless `--allow-rebaseline-audit` is passed), scopes scenario and profile
parity to the compared suite when top-level `suites` partitioning is declared
in `thresholds.json` (`pr_smoke`, `full_adr`, `holdout`), recomputes scores
from exact raw integer fields with metric-aware unit and formula validation
(rejecting incompatible units such as `objects_pre_sharding` vs. `shards`),
enforces per-suite active dimension coverage across focused scenarios with
mandatory `direct` and `tor` profiles (plus mandatory separate `dual` on
`full_adr` and `holdout` suites), enforces
zero-tolerance safety and duplicate-seed trace invariants on 100% of seeds,
evaluates separate per-profile floors across Dimensions 1–4 (auto-failing any
active `null` / `UNMEASURABLE` value, `recovery_completed == false`, or
`edit_converged == false`, enforcing worst-seed bounds on `read_success_rate`
and `data_loss_fraction`, and warning when `> 10%` of individual seeds breach a
latency or cost floor), computes paired per-seed deltas with deterministic 95%
ChaCha20 bootstrap CIs, Full ADR (`n >= 20`) exact two-sided paired Wilcoxon
signed-rank (`alpha = 0.05`, zeros excluded, exact mid-rank tie permutation DP
for `m <= 64`), diagnostic-only exact paired sign tests, and
`max(abs, rel * |baseline_median|)` practical-effect checks, prints a Markdown
comparison table (never collapsing dimensions into a composite number), and
exits non-zero strictly on invalid inputs/coverage, provenance drift,
invariant/determinism failures, or floor breaches.

### Record a milestone snapshot

```sh
collective-sim-cli record \
  --id <milestone-id> \
  --title <label> \
  --suite <smoke|full|holdout> \
  --baseline <baseline.json> \
  [--previous <prev-record-or-baseline.json>] \
  --thresholds scorecard/thresholds.json \
  --out scorecard/records/<milestone-id>.json \
  [--adr <ref>] [--pr <ref>] [--rebaseline-id <id>] \
  [--definition-override <selector>=<id>]... \
  [--amendment <ref|selector=ref>]... \
  [--notes <text>]
```

Validates `--baseline` against `--thresholds` for `--suite` (resolving
optional per-metric `definition_id`, `amendment`, and `rebaseline_id` metadata
from CLI overrides — with unscoped `--amendment <ref>` falling back across all
active metrics — then from `--thresholds`, then canonical defaults), persists
exact raw-recomputed summaries (`median`/`p25`/`p75`/`worst`), zero-tolerance
safety invariants, per-measurement `unit`, `definition_id`, `rebaseline_id`,
`amendment`, `measurement_state` (`measured`, `unmeasurable`, `failed`), and
Floor/Target status in canonical sorted-key JSON, and computes deltas against
`--previous` only across fully compatible series (emitting explicit
`not_comparable` reasons on unit switches, formula amendments, re-baselines,
provenance changes, activations, or unmeasurable/failed runs).

### Generate or verify `scorecard/HISTORY.md`

```sh
collective-sim-cli history \
  [--records-dir scorecard/records] \
  [--thresholds scorecard/thresholds.json] \
  [--out scorecard/HISTORY.md] \
  [--check]
```

Loads all committed milestone records in deterministic chronological order
(skipping canonical `compare --json-out` ADR comparison reports and
`non_simulated_report` companion files while validating milestone records and
stored `median_diff` consistency), segments each
`(suite, scenario, profile, dimension, metric)` trajectory into strictly
compatible series across unit, formula-definition, amendment, re-baseline, and
provenance boundaries, preserves matching raw-baseline `paired` deltas
distinctly from plain differences of medians, renders separate `direct`,
`tor`, and `dual` tables against current Floor and Target without retrospective
comparisons across superseded or incompatible series, distinguishes
`not yet active`, `UNMEASURABLE`/`FAILED`, and measured zero, and writes
`markdownlint-cli2`-clean Markdown. Passing `--check` verifies `--out` matches
bit-for-bit without modifying disk and exits non-zero on drift.

## Stage 1 and Stage 2 scorecard metrics and safety invariants

For every seed, `collective-sim-cli` evaluates active ADR 0008 dimensions
strictly over honest hosts using exact integer raw counters alongside derived
display units:

- **Dimension 1 (Opening Speed)** across eligible read attempts initiated
  during `[t_warm, t_end - T_read_max]`:
  - `read_success_rate`: verified complete reads divided by eligible attempts.
  - `ttfp_p50_ms` and `ttfp_p95_ms`: exact integer-nanosecond nearest-rank
    percentiles across verified complete reads, flagged `censored: true`
    whenever `read_success_rate < X / 100` and emitted as `null`
    (`UNMEASURABLE`) when zero reads complete.
  - `read_bandwidth_amplification`: total honest reader `PeerTransport` wire
    bytes (`tx + rx`) across eligible remote read attempts (including retries,
    corrupt responses, and failed/aborted attempts) divided by delivered
    plaintext bytes of completed remote reads (`null` / `UNMEASURABLE` when
    zero remote reads complete).
- **Dimension 2 (Durability)** on scenarios declaring `departures`:
  - `data_loss_fraction = 1 - (verifiable_surviving_bytes / pre_depart_bytes)`
    evaluated at `t_depart + W_repair` strictly over CID-verified flushed
    durable `LocalStore` objects across surviving honest hosts with
    path-specific Merkle verification along every declared `(edition, path)`
    occurrence from its retained root (and `AccessEnvelope`, when present) down
    to its leaf — a shared CID reachable along another path never repairs a
    broken citation (rejecting `pre_depart_bytes == 0`).
  - `recovery_time_s = t_restored - t_depart` (`null`,
    `recovery_completed = false`, and diagnostic `unrestored_object_fraction`
    if unrecovered) and `time_below_k2_s = t_safe_k2 - t_depart` (`0` if no
    surviving recoverable object fell to 1 copy; `null` if unrecovered),
    evaluated over the horizon's exact surviving verifiable object subset and
    tagged `recovery_scope = "partial_after_loss"` whenever
    `data_loss_fraction > 0`.
- **Dimension 3 (Hosting Cost)** on Stage 2 scenarios:
  - `storage_gb_per_useful_gb`: exact piecewise-constant time-weighted mean
    honest durable bytes over `[t_warm, t_end]` (including corrupt physical
    bytes until repaired/reclaimed and unreclaimed orphans) divided by
    deduplicated active retained `U_corpus` (rejecting `U_corpus == 0`).
  - `traffic_gb_per_useful_gb = sum_h(tx_h + rx_h) / U_corpus` (with separate
    `egress` and `ingress` breakdowns in JSON), plus
    `traffic_gb_per_useful_gb_per_day` whenever `window_days >= 0.25`.
  - Diagnostics: isolated `repair_window_traffic` and `steady_state_traffic`
    wire breakdowns (unioned across overlapping departure waves so bytes are
    never charged twice), `control_traffic_fraction`, `state_bytes_per_host`,
    and `index_entries_per_host` (with decimal gigabytes `1 GB = 10^9 bytes`).
- **Dimension 4 (Edit Cost)** on scenarios declaring `edits`:
  - Rejects any committed no-op edit (`R2 == R1` or `0` changed objects) at
    both the runner boundary and scorer while preserving uncommitted edits as
    convergence failures (`edit_converged = false`).
  - Emits flat per-seed nearest-rank `p50` and `p95` metrics across scheduled
    edits (never summing edits): `shards_changed_per_edit_p50` and
    `shards_changed_per_edit_p95` counting `|Objects(R2) \ Objects(R1)|` with
    `unit: "objects_pre_sharding"`, `bytes_sent_per_edit_p50` and
    `bytes_sent_per_edit_p95` measuring all honest-host `PeerTransport` `tx`
    bytes (including normal control traffic while excluding unrelated
    reader-attributed transmissions via
    `SimPeerTransport::unscoped_per_operation_telemetry`) from local commit
    `t_edit` to `t_propagated`
    (`k_target >= 2` CID-verified flushed copies on distinct honest hosts), and
    `edit_propagation_time_p50_s` / `edit_propagation_time_p95_s`
    (`t_propagated - t_edit`).
  - Any uncommitted or unconverged edit sets `edit_converged = false` (per-seed
    and aggregate), nulls that seed's propagation and completed-transfer byte
    percentiles (and `shards_changed` when uncommitted), preserves observed
    per-edit work in `diagnostics.per_seed_edits`, and fails all applicable
    Edit Cost floors in `compare`.

### Raw JSON contract (Dimensions 2, 3, and 4)

All `per_seed_*` and `*_per_seed` arrays follow the exact order of
`provenance.seeds`. Across-seed `median`, `p25`, `p75`, and `worst` summaries
are exact nearest-rank percentiles ordered using lossless integer comparisons
(`u64` / `u128` cross-multiplied without floating-point rounding); `null`
durations and zero-denominator ratios sort as worst (`+infinity` for
lower-is-better, `-infinity` for higher-is-better) and set `unmeasurable: true`
when the median is undefined.

- **`dimensions.durability`:**
  - Dimension-level fields: `status: "active"`, `recovery_completed` (`true`
    iff every seed completed recovery), `recovery_scope` (`"partial_after_loss"`
    if any seed had `data_loss_fraction > 0`, otherwise `"full"`).
  - `metrics.data_loss_fraction`: display floats (`median`/`p25`/`p75`/`worst`)
    plus `per_seed_bytes: [[lost_bytes, pre_depart_bytes], ...]` (`u64` logical
    plaintext bytes across retained editions, `pre_depart_bytes > 0`).
  - `metrics.recovery_time_s`: display virtual seconds (`median`/`p25`/`p75`/
    `worst`, nullable `null` if unrecovered) paired with exact integer
    nanoseconds (`median_ns`, `p25_ns`, `p75_ns`, `worst_ns`,
    `per_seed_ns: [u64 | null, ...]`), `unmeasurable`, `recovery_completed`,
    `per_seed_recovery_completed`, `recovery_scope`, and
    `per_seed_recovery_scope`.
  - `metrics.time_below_k2_s`: same virtual-second + nullable integer-nanosecond
    layout (`0` if no surviving recoverable object dropped below 2 copies;
    `null` if unrecovered by `t_depart + W_repair`), plus `recovery_scope` and
    `per_seed_recovery_scope`.
  - `diagnostics`: `unrestored_object_fraction` (`per_seed_counts:
    [[unrestored_objects_at_deadline, recoverable_objects], ...]`),
    `pre_depart_bytes_per_seed`, `verifiable_surviving_bytes_per_seed`,
    `recoverable_objects_per_seed`, `permanently_lost_objects_per_seed`,
    `unrestored_objects_per_seed`, `configured_k_target_per_seed`,
    `effective_k_target_per_seed`, `departed_host_count_per_seed`,
    `departed_original_publisher_per_seed`, and `departure_waves_per_seed`.
- **`dimensions.hosting_cost`:**
  - Exact `u128` ratio pairs use `per_seed_byte_ns: [[numerator, denominator],
    ...]` where **every** pair shares the exact piecewise-constant corpus
    integral denominator `window_u_corpus_byte_ns = sum(u_corpus_bytes * dt_ns)`
    over `[t_warm, t_end]` (`u128`, strictly `> 0`), while the numerator depends
    on the metric:
    - `metrics.storage_gb_per_useful_gb.per_seed_byte_ns`:
      `[window_durable_byte_ns, window_u_corpus_byte_ns]`, where
      `window_durable_byte_ns = sum(total_honest_durable_bytes * dt_ns)` over
      `[t_warm, t_end]` (`u128` byte-nanoseconds).
    - `metrics.traffic_gb_per_useful_gb.per_seed_byte_ns` (and nested
      `.egress.per_seed_byte_ns`, `.ingress.per_seed_byte_ns`):
      `[wire_bytes * window_duration_ns, window_u_corpus_byte_ns]` (`u128`),
      scaling raw `[t_warm, t_end]` honest wire bytes (`tx + rx`, `tx`, or `rx`)
      by `window_duration_ns` so `numerator / denominator` equals
      `wire_bytes / mean_u_corpus_bytes`. Exact raw `u64` byte arrays are also
      emitted as `per_seed_wire_bytes`, `egress.per_seed_bytes`, and
      `ingress.per_seed_bytes`.
    - `metrics.traffic_gb_per_useful_gb_per_day` (and nested `.egress`,
      `.ingress`): **omitted** from `metrics` when
      `window_duration_ns < 21_600_000_000_000` (`window_days < 0.25`,
      `diagnostics.steady_state_daily_rate_applicable: false`); **present**
      when `window_days >= 0.25` (`steady_state_daily_rate_applicable: true`).
      Its `per_seed_byte_ns` pairs are
      `[wire_bytes * 86_400_000_000_000, window_u_corpus_byte_ns]` (`u128`,
      scaling by `NANOS_PER_DAY = 86_400 * 10^9` so `numerator / denominator`
      equals `(wire_bytes / mean_u_corpus_bytes) / window_days`).
  - Repair-window vs. steady-state wire isolation under `diagnostics`:
    - `diagnostics.repair_window_traffic`: deduplicated union of honest host
      wire traffic accrued during active departure repair windows intersected
      with `[t_warm, t_end]` (same `per_seed_byte_ns`, `per_seed_wire_bytes`,
      `egress`, and `ingress` layout as `traffic_gb_per_useful_gb`, plus
      `per_seed_control_bytes`, `per_seed_payload_bytes`, and `per_seed_waves`
      recording each wave's individual `[t_depart, min(deadline, t_end)]` raw
      `control_tx_bytes`/`control_rx_bytes`/`payload_tx_bytes`/
      `payload_rx_bytes`/`egress_bytes`/`ingress_bytes`/`total_wire_bytes`).
      Overlapping waves are unioned so overlap bytes are never charged twice.
    - `diagnostics.steady_state_traffic`: exact non-repair wire traffic within
      `[t_warm, t_end]` (same layout plus `per_seed_control_bytes` and
      `per_seed_payload_bytes`), conserving
      `repair_window_traffic + steady_state_traffic == traffic_gb_per_useful_gb`
      exactly on `total`, `egress`, `ingress`, `control`, and `payload` bytes.
    - `diagnostics.edition_retirements` (present only when retirement events
      are scheduled, omitted otherwise so non-retirement and Stage 1 outputs
      stay unchanged): logical-vs.-physical retirement summaries across seeds
      exposing `total_bytes_reclaimed` (`per_seed_bytes`),
      `total_objects_deleted` (`per_seed_counts`),
      `total_remaining_orphaned_bytes` (`per_seed_bytes`, reporting outstanding
      uncollected physical orphan bytes across surviving honest hosts at
      `t_end`, deduplicated by `(host_id, cid)` across retirement events and
      reconciled against final durable storage so repeated `unpin_only` never
      double-counts and later `collect_unreferenced` clears reclaimed bytes),
      `post_grace_storage_gb_per_useful_gb` (exact piecewise-constant
      `per_seed_byte_ns` storage ratio over `[post_grace_start_ns, t_end]`),
      `post_grace_start_ns_per_seed`, `post_grace_duration_ns_per_seed`, and
      `per_seed_events` preserving each retirement event's raw counts, mode,
      and grace boundary.
  - Additional `diagnostics`: `control_traffic_fraction` (`per_seed_bytes:
    [[control_bytes, total_wire_bytes], ...]`), `state_bytes_per_host` and
    `index_entries_per_host` (`per_seed_counts: [[total, surviving_honest_hosts],
    ...]`, `per_seed_p50`, `per_seed_max`), `window_duration_ns` (`u64`),
    `window_days` (`f64`), `steady_state_daily_rate_applicable` (`bool`),
    `u_corpus_at_warm_bytes_per_seed`, `u_corpus_at_end_bytes_per_seed`,
    `u_corpus_mean_gb_per_seed`, `mean_durable_gb_per_seed`,
    `window_egress_bytes_per_seed`, `window_ingress_bytes_per_seed`,
    `window_egress_gb_per_seed`, `window_ingress_gb_per_seed`,
    `window_control_bytes_per_seed`, `window_payload_bytes_per_seed`, and
    `durable_storage_samples_per_seed` (`1 GB = 10^9 bytes`).
- **`dimensions.edit_cost`:**
  - Dimension-level fields: `status: "active"`, `edit_converged` (`true` iff
    every seed's scheduled edits committed and converged), and
    `per_seed_edit_converged: [bool, ...]`.
  - `metrics.shards_changed_per_edit_p50` and
    `metrics.shards_changed_per_edit_p95`: exact integer summaries
    (`median`/`p25`/`p75`/`worst`, nullable when uncommitted),
    `per_seed_counts: [u64 | null, ...]`, `unit: "objects_pre_sharding"`, and
    `unmeasurable`.
  - `metrics.bytes_sent_per_edit_p50` and `metrics.bytes_sent_per_edit_p95`:
    exact integer summaries (`median`/`p25`/`p75`/`worst`, nullable when
    uncommitted or unconverged), `per_seed_bytes: [u64 | null, ...]`,
    `unit: "bytes"`, and `unmeasurable`.
  - `metrics.edit_propagation_time_p50_s` and
    `metrics.edit_propagation_time_p95_s`: virtual-second display summaries
    paired with exact nullable integer nanoseconds (`median_ns`, `p25_ns`,
    `p75_ns`, `worst_ns`, `per_seed_ns: [u64 | null, ...]`), `unit: "s"`,
    `unmeasurable`, `edit_converged`, and `per_seed_edit_converged`.
  - `diagnostics`: `scheduled_edits_per_seed`, `committed_edits_per_seed`,
    `converged_edits_per_seed`, and `per_seed_edits` preserving every
    scheduled edit's raw `edit_index`, `scheduled_at_ns`, `committed`,
    `converged`, `k_target`, `objects_changed`, `new_object_bytes`,
    `observed_tx_bytes`, `observed_control_tx_bytes`,
    `observed_payload_tx_bytes`, `bytes_sent_per_edit`, and
    `propagation_duration_ns`.

Zero-tolerance safety invariants are verified on 100% of seeds, exiting
non-zero on any violation:

- `corrupt_accepted_count == 0`
- Every honest host's `durable_bytes <= budget` (and `live_bytes <= budget`)
- `pinned_eviction_count == 0`

## Shared-DAG workloads and logical vs. physical accounting

Stage 2 `dag` manifests default to strict unshared trees when `dag.sharing` is
omitted or `null`, preserving prior behavior and Stage 1 provenance. Scenarios
exercising intra-edition DAG diamonds
([ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)) may opt
into bounded cross-branch sharing via `dag.sharing`:

- **Explicit regression rules:** `shared_leaves` (`{ "source": <idx>,
  "targets": [<idx>, ...] }`, requiring `dag.depth >= 2`) and `shared_subtrees`
  (`{ "source": [<digit>, ...], "targets": [[<digit>, ...], ...] }`, requiring
  `dag.depth >= 3` and `2 <= prefix.len() < dag.depth`). All targets in a rule
  must span distinct parent branches, match the source's exact depth and full
  leaf span, avoid alias chains or nested target conflicts, and stay within
  `max_fan_in` (`2..=64`, default `16`).
- **Seeded parameterized sharing:** `subtree_share_bps` (at optional
  `subtree_depth`, defaulting to `dag.depth - 1`) and `leaf_share_bps`
  (`0..=10000`) deterministically generate highly shared DAG-diamond workloads
  across distinct parent branches from a dedicated ChaCha20 substream while
  strictly honoring `max_fan_in`.
- **Real object sharing across encryption modes:** Target branches reuse the
  canonical source's exact `ObjectRef` (identical `Cid` and `ObjectKey` in
  `keyed` and `keyed_envelope` modes) without emitting unreachable orphan
  objects, keeping the DAG acyclic and leaf path addressing deterministic. In
  unencrypted `public` mode, validation, parameterized sharing, and DAG
  construction enforce canonical branch uniqueness and `max_fan_in` against
  actual generated `Cid`s, explicitly rejecting short-payload configurations or
  resolved graphs that cannot satisfy those invariants.
- **Separate logical vs. physical accounting:**
  - *Path-specific survival:* The Stage 2 observer verifies every declared
    `(edition_index, leaf_position)` occurrence along its own fixture
    `path_cids` against blind host-visible `ObjectEnvelope::links` (zero entity
    or key decoding in storage or transport). Losing the sole copy of one
    parent breaks only the occurrence(s) traversing that parent even when the
    same physical leaf CID remains reachable via another branch.
  - *Logical corpus (`U_corpus`):* Counts the initial logical corpus across
    declared occurrences plus net new/altered logical `(leaf_position,
    revision)` bytes across retained editions — never multiplied by replicas,
    `AccessEnvelope` wrappers, or unchanged editions.
  - *Physical storage and edit diffs:* `LocalStore` durable bytes and
    `EditDiff::Exact` changed-object sets remain strictly deduplicated by
    physical `Cid`, and blind `CollectUnreferenced` retirement preserves any
    shared child still referenced by another retained branch or edition.

## Determinism verification

Integration tests under `crates/collective-sim-cli/tests/` execute the compiled
`collective-sim-cli` binary in separate OS processes on the same seed and
verify bit-identical trace fingerprints, metrics, and canonical JSON outputs
(and a distinct trace fingerprint for `seed + 1`). Running `./tools/check`
executes these checks automatically via `cargo test --locked`.
