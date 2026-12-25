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
`DagNode` Merkle DAG generator (`src/dag_workload.rs`) layered on top of
`collective-host`'s generic Merkle DAG APIs, loads versioned JSON scenario
manifests and network link profiles (`direct`, `tor`, and mixed `dual`), drives
Stage 2 lifecycles (`replication`, `departures`, `sleep_outages`, `edits`,
`edition_retirements`) with zero-timer continuous durable-storage sampling and
per-`OperationId` control-vs.-payload wire telemetry (`src/stage2.rs`), runs
deterministic multi-seed evaluations, computes Stage 1 Opening Speed scorecard
metrics, enforces zero-tolerance safety invariants, and emits canonical
sorted-key JSON.

`collective-sim-cli` never depends on `runtime = "io"` or
`runtime = "isolated"` `implementation` crates (`collective-tokio`,
`collective-http`, `collective-storage-fs`, `collective-tor`, or
`collective-mount`).

## Usage

### Run one scenario and profile

```sh
collective-sim-cli run \
  --scenario <scenario.json> \
  --profile <profile.json> \
  --seeds <seed1,seed2,...> \
  [--output <scorecard.json>] \
  [--seed-set-id <id>]
```

- `--scenario <path>` — path to a versioned (`schema_version: 1`) scenario
  manifest JSON file declaring honest host count and cohorts, collection
  fixture parameters, reader workload schedules, hostile peer behaviors,
  read timeout deadline (`T_read_max`), and warmup/measurement windows.
- `--profile <path>` — path to a versioned (`schema_version: 1`) link profile
  JSON file configuring `direct`, `tor`, or `dual` access-link and 6-hop Tor
  circuit parameters per cohort.
- `--seeds <list>` — comma-separated list of unique unsigned 64-bit integer
  seeds (supporting inclusive ranges such as `1000..=1004`).
- `--output <json>` — optional output path for ADR 0008 canonical sorted-key
  UTF-8 JSON containing provenance SHA-256 hashes, per-seed trace fingerprints,
  raw integer counters, across-seed `median`/`p25`/`p75`/`worst` summaries, and
  safety-invariant results.
- `--seed-set-id <id>` — optional provenance label identifying the seed set.

### Run the Stage 1 PR smoke suite

```sh
collective-sim-cli smoke \
  [--scenarios-dir scenarios/smoke] \
  [--profiles-dir scenarios/profiles] \
  [--seeds <list>] \
  [--seed-set-id <id>] \
  [--output <candidate.json>]
```

Discovers all `*.json` manifests under `--scenarios-dir`, executes each across
both `direct.json` and `tor.json` from `--profiles-dir` on paired seeds
(defaulting to the manifest's declared `seeds` or `1000..=1004`), verifies
duplicate-seed trace repeatability on every declared seed, and emits one
canonical sorted-key JSON report with Stage 2–4 dimensions tagged
`status: "not_yet_active"`.

### Compare a candidate scorecard against a baseline

```sh
collective-sim-cli compare \
  --baseline scorecard/baselines/smoke-stage1.json \
  --candidate <candidate.json> \
  --thresholds scorecard/thresholds.json \
  [--markdown-out <summary.md>] \
  [--json-out <comparison.json>] \
  [--allow-rebaseline-audit]
```

Verifies exact provenance compatibility (`simulator_version`, `suite`,
`scenario_manifest_sha256`, `link_profile_sha256`, `seed_set_id`, and `seeds`
unless `--allow-rebaseline-audit` is passed), enforces zero-tolerance safety
and duplicate-seed trace invariants on 100% of seeds, evaluates separate
`direct` and `tor` floors (including worst-seed bounds for
`read_success_rate`), computes paired per-seed deltas with deterministic 95%
ChaCha20 bootstrap CIs, prints a Markdown comparison table (never collapsing
dimensions into a composite number), and exits non-zero on any provenance,
invariant, or floor failure.

## Stage 1 scorecard and safety invariants

For every seed, `collective-sim-cli` evaluates ADR 0008 Dimension 1 (**Opening
Speed**) strictly over honest hosts and eligible read attempts initiated during
`[t_warm, t_end - T_read_max]`:

- `read_success_rate`: verified complete reads divided by eligible attempts.
- `ttfp_p50_ms` and `ttfp_p95_ms`: exact integer-nanosecond nearest-rank
  percentiles across verified complete reads, flagged `censored: true` whenever
  `read_success_rate < X / 100` and emitted as `null` (`UNMEASURABLE`) when
  zero reads complete.
- `read_bandwidth_amplification`: total honest reader `PeerTransport` wire
  bytes (`tx + rx`) across eligible remote read attempts (including retries,
  corrupt responses, and failed/aborted attempts) divided by delivered
  plaintext bytes of completed remote reads (`null` / `UNMEASURABLE` when zero
  remote reads complete).

Zero-tolerance safety invariants are verified on 100% of seeds, exiting
non-zero on any violation:

- `corrupt_accepted_count == 0`
- Every honest host's `durable_bytes <= budget` (and `live_bytes <= budget`)
- `pinned_eviction_count == 0`

## Determinism verification

Integration tests under `crates/collective-sim-cli/tests/` execute the compiled
`collective-sim-cli` binary in separate OS processes on the same seed and
verify bit-identical trace fingerprints, metrics, and canonical JSON outputs
(and a distinct trace fingerprint for `seed + 1`). Running `./tools/check`
executes these checks automatically via `cargo test --locked`.
