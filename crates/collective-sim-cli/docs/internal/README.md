# `collective-sim-cli` internals

[`main`](../../src/main.rs) dispatches [parsed commands](../../src/cli.rs)
and owns process exit codes. [`config`](../../src/config/mod.rs) validates
scenario and profile JSON and hashes the original file bytes for provenance.
[`json`](../../src/json.rs) preserves exact integer counters and sorts
object keys on output. See the [command guide](../external/README.md)
for inputs and outputs.

| Scorecard task | Implementation | Tests |
| --- | --- | --- |
| [Trace a suite seed through replay](#follow-a-simulation-seed) | [`run_suite`](../../src/suite.rs) schedules two passes through [`run_single_seed`](../../src/runner/mod.rs). | [Workload replay](../../src/runner/tests/opening_speed_and_wire.rs), [parallel suites](../../tests/stage2_suites_e2e.rs) |
| [Track Stage 2 edits and departures](./stage2.md) | [Event scheduling](../../src/runner/lifecycle.rs) and [`Stage2Observer`](../../src/stage2/observer.rs) | [Edit windows](../../src/runner/tests/edits.rs), [repair deadlines](../../src/runner/tests/departures.rs) |
| [Score the primary runs](./scoring.md) | [`ScorecardReport::from_seed_results`](../../src/scorecard/mod.rs) | [Dimension summaries and missing measurements](../../src/scorecard/tests.rs) |
| [Compare a candidate with its baseline](./scoring.md#compare-paired-seeds) | [`ParsedScorecardReport::from_path`](../../src/compare/report_parser.rs), then [`compare_scorecards`](../../src/compare/engine.rs) | [Coverage and floors](../../src/compare/tests/stage2_coverage.rs), [CLI diagnostics](../../tests/sim_cli_e2e/smoke_and_compare.rs) |
| [Record a milestone and check history](./scoring.md#follow-a-metric-across-milestones) | [`record_milestone`](../../src/milestone/record.rs) and [`run_history_command`](../../src/milestone/history.rs) | [Series boundaries and ledger drift](../../tests/milestone_history_e2e.rs) |

Product evidence and [supplemental experiments](../external/README.md#supplemental-runs)
produce separate reports. They are neither inputs to the scorecard
comparison nor official milestones.

| Supplemental task | Implementation | Tests |
| --- | --- | --- |
| [Explain an adaptive filesystem verdict (FSX-18)](./scoring.md#adaptive-filesystem-verdict) | [`Task::Verdict`](../../src/filesystem/corpus/gate/adaptive.rs) passes sealed evidence to [`verdict::render`](../../src/filesystem/corpus/gate/adaptive/verdict.rs). | [Decision rules](../../src/filesystem/corpus/gate/adaptive/tests.rs), [incomplete evidence and opt-in Smoke](../../tests/sim_cli_e2e/filesystem_adaptive.rs) |
| [Check a filesystem read](#follow-a-filesystem-read) | [`filesystem::execute`](../../src/filesystem.rs) | [Verified paths and replay](../../tests/sim_cli_e2e/filesystem_read.rs) |
| [Change the public archive inputs](#reuse-the-public-archive-inputs) | [Corpus generator](../../src/filesystem/corpus.rs) and [logical model](../../src/filesystem/corpus/logical.rs) | [Edit histories and identity](../../tests/sim_cli_e2e/filesystem_corpus.rs) |
| [Simulate snapshot membership](#replay-membership-under-load) | [Membership driver](../../src/filesystem/corpus/membership/trial/driver.rs) and [report](../../src/filesystem/corpus/membership/trial/report.rs) | [Cross-process replay and companion checks](../../tests/sim_cli_e2e/filesystem_read.rs) |
| [Measure real snapshot owners](../external/membership-benchmark.md) | [Process orchestration](../../src/filesystem/corpus/membership/trial/machine/run.rs), [HTTP oracle](../../src/filesystem/corpus/membership/trial/machine/wire.rs) and [counters](../../src/filesystem/corpus/membership/trial/machine/resources.rs) | [Bounded checks and opt-in 10,000 joins](../../src/filesystem/corpus/membership/trial/machine/tests.rs) |
| [Measure independent shares](#follow-one-share-withdrawal) | [Paired driver](../../src/filesystem/corpus/shares/mod.rs) and [decision](../../src/filesystem/corpus/shares/report.rs) | [Limits and cancellation](../../src/filesystem/corpus/shares/tests.rs), [command replay](../../tests/sim_cli_e2e/filesystem_read.rs) |
| [Pair clean and degraded service](./stage2.md#pair-clean-and-degraded-service) | [Generated inputs](../../src/traffic/resilience/fixture.rs) and [paired driver](../../src/traffic/resilience/mod.rs) | [Pair rejection](../../src/traffic/resilience/tests.rs), [cross-process replay](../../tests/sim_cli_e2e/stage2_dag.rs) |
| [Register product evidence](./scoring.md#register-product-evidence) | [Case registry](../../src/compare/product/plan.rs) and [comparison](../../src/compare/product/analysis.rs) | [Validation and rollback](../../src/compare/product/tests.rs) |

## Follow a simulation seed

1. [`run_suite`](../../src/suite.rs) builds a primary and replay task for
   each scenario, profile and seed. `run` uses the same worker pool but
   only one pass. Keep each simulator single-threaded and assemble results
   by task index, never completion order.
2. [`run_single_seed_inner`](../../src/runner/mod.rs) creates a fresh
   `collective_sim::Simulator` for each pass. Each host context supplies
   the clock, random streams, child task group, transport and store for
   `HostCapabilities`. The runner builds a `collective_host::Host` and
   registers its peer handler on that context.
   Suites and experiments use the ordinary `HostConfig` constructor.
3. [`publish_initial_dataset`](../../src/runner/workload.rs) uses the
   [Stage 1 library fixture](../../src/fixture.rs) or
   [Stage 2 synthetic Merkle DAG](../../src/dag_workload.rs). Seed the
   initial holders before starting background replication.
4. Follow the [Stage 2 lifecycle and observer](./stage2.md) through the last
   virtual instant. Capture the trace fingerprint before shutdown.
5. Back in `run_suite`, [check the replay](#preserve-replay-order).
   Only the primary contributes samples to [scoring](./scoring.md).
   The [suite report](../../src/scorecard/suite_report.rs) counts a
   replay mismatch as a safety failure.

The optional [traffic](../external/traffic-experiment.md),
[per-host load](../external/fairness-experiment.md),
[repair attribution](./stage2.md#join-repair-decisions-to-costs) and
[storage](../external/storage-experiment.md) experiments use the same
path and check the result against an unmetered replay.
The [hosting sweep](./stage2.md#separate-scale-effects) combines storage
and traffic observation on a fixed set of generated manifests.
The [scale trial](./stage2.md#check-a-cost-model) reuses its exact runs
and keeps large, sparse reads separate from cost predictions.
The [two-home trial](./stage2.md#account-for-two-homes) pairs those
samples with a payload-only calendar and a small verified recovery.
The [transport sensitivity study](./stage2.md#isolate-link-and-timer-effects)
reuses those checks on derived inputs, not new scorecard scenarios.
The [absence study](./stage2.md#separate-sleep-from-loss) compares that
same control with one diagnostic-only deferral after a real root probe.
The [coordination study](./stage2.md#trace-competing-repairs) uses only
local observations to decide whether to start a competing repair.
The [inventory study](./stage2.md#price-inventory-checks) separates
discovery from repeated root and descendant probes on five hosts.
The [90-day calendar](./stage2.md#replay-a-synthetic-calendar) uses the
same simulator and lifecycle actions outside the scorecard suites.
The [population trial](./stage2.md#compare-correlated-availability)
uses those actions to separate local uptime from verified service.

## Read a library citation

Stage 1 and bootstrap use the [library fixture](../../src/fixture.rs)
with `0x82` serialization. Select the exact schema and check every
required link before following a reference. Keyed library writes use
the publisher's `library-publish` stream, separate from envelope grants.
[`library-replay`](../../src/library_replay.rs) uses the same reader
and writer with fixed public and keyed citations.
The [bootstrap report](../../src/bootstrap/report.rs) hashes the fixture
source. Reproduce [archived ADR 0020 runs](../../../../scorecard/records/README.md#adr-0020-first-verified-page-after-publisher-loss)
at their recorded revision, not with the current fixture.

Share [host and link setup](../../src/read_sim.rs) with
filesystem reads, not the schemas. `Host::write_objects` and
`Host::fetch_object_bytes` see only stored bytes and bare CIDs.
The [conformance and process tests](../../tests/sim_cli_e2e/library_replay.rs)
compare each path with the published vectors, not another writer run.

## Follow an offline grant

With `recipient-trial`, the [DPC-4 driver](../../src/recipient/mod.rs)
keeps the [encrypted folder](../../src/recipient/folder.rs) fixed.
Check every [HPKE slot](../../src/recipient/envelope.rs) before sorting.
Never give the reader that order. The [backup](../../src/recipient/network.rs)
takes only encoded objects and bare roots. Restart both stores and check
local hits before the [offline audit](../../src/recipient/audit.rs).
Keep [machine counters](../../src/recipient/benchmark.rs) out of replay.
Match the two [reports](../external/recipient-experiment.md) by archive
hash. Neither is evidence of recipient anonymity.

```sh
cargo test --locked --release -p collective-sim-cli \
  --features recipient-trial --bin collective-sim-cli \
  --test sim_cli_e2e recipient
```

## Preserve replay order

Keep the named ChaCha20 substreams and draw order in `run_single_seed_inner`
and its helpers stable. Register sleep/wake, departures, edits, retirements,
then reads in that order. Even same-time events affect the
[trace fingerprint](../../../collective-sim/src/trace.rs).

Suites compare fingerprints, measurements, safety, and Stage 2 telemetry
between passes. The [library](../../tests/sim_cli_e2e/stage1_library.rs)
and [DAG](../../tests/sim_cli_e2e/stage2_dag.rs) tests also check for
byte-identical JSON across processes. See the
[suite tests](../../tests/stage2_suites_e2e.rs) for parallel execution and
holdout isolation, and the
[shard replication simulation tests](../../tests/shard_replication_sim.rs)
for ADR 0014 multi-host shard pulls, recovery, safe release, and
control-vs-payload wire splits.

The [living collection tests](../../tests/collection_wire_sim.rs) replay
explicit peer pulls on direct and Tor links, including rollback, proof relay,
rotation and private-pool admission. A [test-only adapter](../../../collective-transport/tests/support/sessions.rs)
binds proofs to channels before any pulls. The simulator slot only selects
the channel. These tests audit request and reply bytes without enabling
discovery, `head_discovery_time_s` or new Stage 2 workloads.

## Follow a first-peer search

The [bootstrap driver](../../src/bootstrap/mod.rs) alone places the
[library fixture](../../src/fixture.rs), schedules losses and knows the
expected path. Never pass that state or the shard `Catalog` to the
[reader](../../src/bootstrap/reader.rs). On a local miss it uses
[`ContactPolicy`](../../../collective-host/src/contact/search.rs), then
queries only rechecked neighbors. Keep the policy across visits, not
sessions or provider lists.

The [session doubles](../../src/bootstrap/session.rs) frame introductions
and host requests over the simulator. A simulator slot binds a channel;
it cannot supply private admission. The [audit](../../src/bootstrap/audit.rs)
matches pre-dispatch attempts, network hooks, replies and sender totals.
The [report](../../src/bootstrap/report.rs) checks both trace and
observations on fresh runs. [Scoring](../../src/bootstrap/scoring.rs)
keeps cold starts apart from returning readers. Only the explicit
[gate](../../src/bootstrap/gate.rs) can advance a frozen Full report
to Holdout. See the [experiment guide](../external/bootstrap-experiment.md)
and [cross-process tests](../../tests/sim_cli_e2e/bootstrap.rs).

## Follow a verified return

The [reconnect driver](../../src/reconnect/mod.rs) fixes the listeners,
introductions, faults and expected identity before either arm runs.
Keep that answer out of the [laptop](../../src/reconnect/reader.rs).
Its host task retains contact history across simulator sleep, not a
reusable connection. The [network adapter](../../src/reconnect/network.rs)
uses scoped sessions for both the update feed and the library. Keep
[statement and channel tickets](../../src/reconnect/evidence.rs) separate.

The [checks](../../src/reconnect/audit.rs) compare live proof, lineage
and revision with the schedule and reconcile sender bytes by call. The
[report](../../src/reconnect/report.rs) counts a replayed pair once.
See the [trial guide](../external/reconnect-experiment.md) and
[process tests](../../tests/sim_cli_e2e/reconnect.rs).

With `--audit`, [privacy](../../src/reconnect/privacy/mod.rs) joins the
reader's route decisions, the pre-fault call hook and the simulator's
private capture **after** teardown. [Events](../../src/reconnect/privacy/events.rs)
checks session and circuit lifetimes against the trace and per-host counters.
[Wire checks](../../src/reconnect/privacy/wire.rs) match the actual offers,
including proofs that failed, to their permitted scope and frame layout.
Keep pool rosters and key markers in the driver, never in a handler.
The [shared-role trial](../../src/reconnect/privacy/roles.rs) uses a fresh
simulator so its streams cannot perturb return timings. [Negative tests](../../src/reconnect/privacy/tests.rs)
alter captured evidence, not host decisions.

The [D7 fixture](../../src/reconnect/privacy/hygiene.rs) reconciles each
counter against the capture. Pair the shared roles with the already
checked `dual` move and retry by seed, never by completion order. Count
only verified read windows for scope changes. Keep the evidence and
replay digest in memory. Export only the [aggregate checks](../external/reconnect-experiment.md#bounded-privacy-fixture).

The [passive reader fixture](../../src/reconnect/passive/fixture.rs) uses
fresh simulators with fingerprint-only traces, not the audit. Attach
transcript sinks only to sampled handlers. Direct labels model visible
addresses, never authentication. On simulated Tor use a proved temporary
`ClientWindows` handle, never the simulator source. Keep trace, counters,
visit order and answers out of the [predictor](../../src/reconnect/passive/observer.rs).
See [projection and calibration](./scoring.md#register-product-evidence).

The [holder and publisher fixtures](../../src/reconnect/attribution/fixture.rs)
reuse the scoped services, not the audit. The [schedule](../../src/reconnect/attribution/mod.rs)
chooses the same visits and authors before mapping collections onto a
profile. Only sampled [transport boundaries](../../src/reconnect/attribution/transport.rs)
record replies and root hints. Keep machine assignments, commit grouping,
failure controls and channel tickets out of the [estimators](../../src/reconnect/attribution/observer.rs).
Match their fixed answers to active roles and emitted events afterward.

## Follow a filesystem read

[`filesystem`](../../src/filesystem.rs) runs a [fixed public snapshot](../external/filesystem-read.md)
outside the scenario runner. Only the publisher registers a handler. The
`collective-fs` reader asks `Host::fetch_object_bytes` for bare CIDs.
`ReadLog` checks those lookups separately from the decoded requests seen
by a pass-through simulator hook. With one reader and no background work,
reader telemetry deltas isolate each operation. The [process test](../../tests/sim_cli_e2e/filesystem_read.rs)
rebuilds the snapshot from the report and checks both profiles against it.

## Replay membership under load

The [SCM-5 workload](../../src/filesystem/corpus/membership/trial/workload.rs)
freezes the [shared inputs](#reuse-the-public-archive-inputs) before
either arm. Keep [fixed slots](../../src/filesystem/corpus/membership/trial/control.rs)
independent of the real catalog. Both use the draft path reader and
the same [simulated GetObject routes](../../src/filesystem/corpus/membership/trial/network.rs).
Only providers have handlers. Match decoded calls to the oracle, reconcile
both interfaces and start each access wave on fresh links.

[Pending work](../../src/filesystem/corpus/membership/trial/driver/pending.rs)
holds actual replies on bounded channels. Start both tasks before waiting.
The old receiver must be gone before alias reuse; the other task stays
live. Check [the report](../external/membership-experiment.md) and
[product projection](./scoring.md#register-product-evidence) with:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e membership
```

## Follow one share withdrawal

The [PW E3 schedule](../../src/filesystem/corpus/shares/workload.rs)
sizes the membership fixtures without changing the membership control.
Keep the expected live grants in the driver. [Simulation](../../src/filesystem/corpus/shares/simulation.rs)
uses one host per owner, with an accepted visitor lane per connection.
The [model](../../src/filesystem/corpus/shares/model.rs) binds that lane
to one generation before dispatch. Revoke reply validity, wait for the
guards, then retire claims. Reconcile the [traffic probe](../../src/traffic/mod.rs)
and replay both the trace and observations.

The [machine driver](../../src/filesystem/corpus/shares/machine.rs)
launches the [instrumented preview](../../../collective-cli/docs/internal/README.md#measure-independent-shares)
as a child, never as a dependency. [Socket observations](../../src/filesystem/corpus/shares/machine/peer.rs)
and [resource sampling](../../src/filesystem/corpus/shares/machine/observe.rs)
stay out of virtual time. The two drivers must agree on the checked
receipts, charges and answers, not on timing or framing costs.
See [how to read the report](../external/share-experiment.md).

## Reuse the public archive inputs

For [SCM-4](../external/membership-benchmark.md), keep the [answer checks](../../src/filesystem/corpus/membership/trial/machine/driver.rs)
in this process. Start the [trial-only owners](../../../collective-cli/src/session/readers/trial.rs)
as children, never dependencies. Reuse SCM-5's phases and paired statistics,
not its slot model, links or virtual clock. Count each root only after the
commit receipt. Drop every unfinished exchange before acknowledging stop.
Keep the [advisory report](../../src/filesystem/corpus/membership/trial/machine/report.rs)
out of replay and `product_evidence`.

For [many joined snapshots](../external/filesystem-corpus.md#many-snapshots-few-active-reads),
use [`membership::Population`](../../src/filesystem/corpus/membership.rs)
in both drivers. Stream `member(i)` in join order, serve its `inline`
root by CID and discard the scratch objects. Regenerate on demand.
`materialize` checks a complete example against the ordinary writer.
Keep [the schedule and answers](../../src/filesystem/corpus/membership/operations.rs)
in the driver, not the reader. Never count metadata or a local root
check as a join. Run the [large uniqueness check](../../src/filesystem/corpus/membership/tests.rs)
only on request:

```sh
cargo test --locked --release -p collective-sim-cli \
  --bin collective-sim-cli membership::tests::stress_prefixes -- --ignored
```

The [corpus generator](../../src/filesystem/corpus.rs) shares the small
snapshot inputs, not the network harness. The [logical model](../../src/filesystem/corpus/logical.rs)
establishes equivalent editions and request answers before any writer
runs. Keep layout choices out of the [workload fingerprint](../external/filesystem-corpus.md).
The [flat control](../../src/filesystem/corpus/flat.rs) checks limits before
materializing inputs. [Graphs](../../src/filesystem/corpus/graph.rs) follow
verified links from one public root, excluding temporary and retired objects.
The [identity check](../../src/filesystem/corpus/identity.rs) compares ordered
parts, file and directory nodes, roots and the exact reachable bytes.

The [personal web generator](../../src/filesystem/corpus/personal_web.rs)
freezes the operations and cache schedule before building any objects.
Use the [recursive editor](../../src/filesystem/corpus/combined/writer.rs)
in flat mode against the ordinary snapshot builder. FSX-18 also exercises
both adaptive layouts. Withhold all graphs
on a single identity mismatch. During [playback](../external/filesystem-experiment.md#personal-web)
take the first timestamp only after the application reader returns a
verified window. Check the whole result against the oracle before giving
credit. A Gear part straddling two playback windows should produce a
local hit, not a second transfer. Local hits need no simulated time estimate.

The [mount plan](../../src/filesystem/corpus/browsing.rs) shares that
gate, `reads::targets`, path proofs and fault CIDs. Send declarative
inputs, never draft objects, to the [separate example](../../../collective-cli/examples/browsing/mod.rs).
The [ledger](../../src/filesystem/corpus/browsing/ledger.rs) reconstructs
the encoded bill from the original graph and checks cache transitions.
[Score](../../src/filesystem/corpus/browsing/score.rs) only after
matching the freshly generated plan. Keep the [paired limits](../../src/filesystem/corpus/browsing/metrics.rs)
out of scorecard comparisons. See [driver-free verification](../external/mount-benchmark.md#check-without-a-driver).

With `compression-trial`, [DPC-2](../external/compression-experiment.md)
hashes the original fixture before appending [encoded samples](../../src/filesystem/corpus/compression/media.rs).
Keep [codec selection and bounds](../../src/filesystem/corpus/compression/codec.rs)
at the binary edge. Only linkless inline files and data leaves reach it.
The recursive editor and `DataReader` use the selected policy, never an
oracle or a decoded shadow store. [Storage accounting](../../src/filesystem/corpus/compression/storage.rs)
checks the uncompressed costs against public v1 independently and probes
forced encodes outside the writer. [Pair](../../src/filesystem/corpus/compression/comparison.rs)
the ordinary replay reports before interpreting the separate
[local measurements](../../src/filesystem/corpus/compression/local.rs).
Exercise the tiny cross-process replay and rejection cases with:

```sh
cargo test --locked --release -p collective-sim-cli \
  --features compression-trial --bin collective-sim-cli \
  --test sim_cli_e2e compression_
```

The [publication trial](../../src/filesystem/corpus/publication/mod.rs)
uses just the generated blog and one photo. [Freeze](../../src/filesystem/corpus/publication/fixture.rs)
the reviewed imports and forbidden IDs before either arm. Keep the
[folder and release tips](../../src/filesystem/corpus/publication/history.rs)
disjoint. [Readers](../../src/filesystem/corpus/publication/network.rs)
follow verified links, not the driver's expected inventory. Check the
whole history before displaying a publication number. The separate
probe client knows private IDs; neither reader does. [Storage](../../src/filesystem/corpus/publication/storage.rs)
samples the same store before and after retirement. See the
[trial limits](../external/publication-experiment.md) and
[failure tests](../../src/filesystem/corpus/publication/tests.rs).

The [catch-up driver](../../src/filesystem/corpus/publication/catch_up/mod.rs)
starts each arm with the same P1 pin. Keep the [timeline and answers](../../src/filesystem/corpus/publication/catch_up/fixture.rs)
out of the [reader](../../src/filesystem/corpus/publication/catch_up/reader.rs).
Accept the newest signed head before fetching its target. Check historical
proofs without resubmitting them as current heads. Bind the file before
pausing. The [grant and fault hook](../../src/filesystem/corpus/publication/catch_up/wire.rs)
use exact requests, not call ordinals. Reconcile two traffic batches
at the proof/content boundary. See the [paired results](../external/catch-up-experiment.md)
and [failure tests](../../src/filesystem/corpus/publication/catch_up/tests.rs).

The [content trial](../../src/filesystem/corpus/content/mod.rs) freezes one
[workload](../../src/filesystem/corpus/content/fixture.rs) before writing
public v1 and two experimental private graphs. Pin the
[arm](../../src/filesystem/corpus/content/codec.rs) through every read.
Keep the disposable key stream separate from file bytes and link seeds.
Count keyed references before deduplicating visible links. The driver
recovers keys from authenticated indexes and scans the host-visible bytes.
Only bare CIDs and raw objects reach the [provider and helper](../../src/filesystem/corpus/content/network.rs).
Both use checked maps, not the draft-only object store. Select the arm's
wire profile once for the client, provider and `ReadLog`: public `0x01`
or draft `0x81`, never by inspecting incoming bytes. Pair
[deltas](../../src/filesystem/corpus/content/delta.rs) by operation and
network seed or by resident [measurement](../../src/filesystem/corpus/benchmark/measure.rs).
See the [rejection tests](../../src/filesystem/corpus/content/tests.rs)
and the separate [audit gate](../external/content-encryption-experiment.md#implementation-screen).

For [DPC-5](../external/dpc-experiment.md), the [fixture](../../src/filesystem/corpus/dpc/fixture.rs)
maps each history-gated flat object to its application reference. Reuse
only the immediate parent's unchanged capabilities. The [codec](../../src/filesystem/corpus/dpc/codec.rs)
charges CTX framing before choosing compression and authenticates before
expansion. Keep [grant checks](../../src/filesystem/corpus/dpc/grants.rs)
and [path answers](../../src/filesystem/corpus/dpc/reads.rs) outside the
[blind copy loop](../../src/filesystem/corpus/dpc/network.rs). Verify each
disk before sharing its storage classification. Scope the traffic meter
to the initiating future, including concurrent pulls. The [collector](../../src/filesystem/corpus/dpc/evidence.rs)
uses FSX-18 slot checks, not its layout verdicts. Keep [local counters](../../src/filesystem/corpus/dpc/local.rs)
out of [paired observations](../../src/filesystem/corpus/dpc/report.rs).
Resolve `--arm` against the same matrix, one local process per ID.
`measure_arm` drops the inputs and archive before the disk proxy allocates
its buffers. Keep both phases under the same process memory limit.

The [DPC-6a tests](../../src/filesystem/corpus/dpc/interop.rs) use the
same leaf and grant writers. Only CIDs and raw objects cross into the
[Node](../../tests/dpc/brotli.mjs) and [Go](../../tests/dpc/recipient.go)
checks. Keep Go [opt-in](../external/dpc-implementation-path.md#repeat-on-each-host).

The [history case](../../src/filesystem/corpus/history.rs) derives required
pairs from the workload, not successful builds. Give the fresh writer only
the final rows and the editor only the prior graph and operation. Check every
retained root against the oracle and compare duplicate runs before judging
identity. The [page fixture](../../src/filesystem/corpus/graph/pages.rs)
keeps the two failing controls out of production writers.

For [file edit comparisons](../external/filesystem-corpus.md#measuring-file-edits),
use [`fill::evaluate`](../../src/filesystem/corpus/fill.rs) inside the corpus
to get replayed layouts and the gate verdict. Use only eligible published
graphs in later trials. The [local editor](../../src/filesystem/corpus/fill/layout.rs)
branches from the prior draft, not its canonical copy. The [measurements](../../src/filesystem/corpus/fill/measure.rs)
separate the difference between reachable maps from all encoder work.
The [process tests](../../tests/sim_cli_e2e/filesystem_corpus.rs) pin the
inputs.

For [content-defined cuts](../external/filesystem-corpus.md#comparing-content-defined-cuts),
use [`chunks::Policy`](../../src/filesystem/corpus/chunks/cutter.rs) for
matched bounds and [`chunks::evaluate`](../../src/filesystem/corpus/chunks.rs)
for replayed, gated graphs. Count actual streamed cuts before encoding,
not file length divided by the target. The editor receives only the old
graph and splice. Keep [aligned suffix reuse](../../src/filesystem/corpus/chunks/measure.rs)
separate from retained CIDs, especially for repeated bytes.

The [hybrid trial](../../src/filesystem/corpus/hybrid.rs) branches both
drafts and the published graph independently. In the [shared editor](../../src/filesystem/corpus/fill/layout.rs),
`resume_cuts` must start from a canonical parent. Feed whole untouched
parts until the cutter resets at an old boundary. Never use `finish` to
test for a reset. The [audit](../../src/filesystem/corpus/hybrid/measure.rs)
compares skipped bytes with the suffix reconstructed from stored parts.
See the [negative tests](../../src/filesystem/corpus/hybrid/tests.rs)
and [paired results](../external/filesystem-corpus.md#incremental-rechunking).

The [sizing trial](../../src/filesystem/corpus/sizes.rs) shares the chunk
preflight and history gate. Resume multipart edits from the previous
publication. Rebuild the edited file on an inline transition. Keep
the file version in the profile, not the cutter or the host. Only gated
graphs feed the [network measurements and combined inputs](../external/filesystem-sizes.md).

The [tree trial](../../src/filesystem/corpus/trees.rs) shares one ordered
leaf sequence across policies and keeps each prior index for splices.
[Measure](../../src/filesystem/corpus/trees/measure.rs) actual encodes
separately from changes to reachable bytes. Reconstruct all levels from
stored objects for identity and request audits, not from the editor's
state. Only the opt-in reader sees the new schema. See the
[paired results](../external/filesystem-trees.md).

The [combined trial](../../src/filesystem/corpus/combined.rs) pairs the
flat control with one ordered tree. The [writer](../../src/filesystem/corpus/combined/writer.rs)
reopens the last part on append, splices the prior index and replaces
the file reference through the catalog editor. The [reader](../../src/filesystem/corpus/combined/reader.rs)
selects inline or indexed content by verified schema, not the oracle.
Check the [whole logical image](../../src/filesystem/corpus/combined/measure.rs)
even when the flat control cannot build it. See the
[Smoke case and expected failures](../external/filesystem-experiment.md#combined-public-tree).

The [adaptive directory case](../../src/filesystem/corpus/catalogs.rs)
uses the same recursive editor with fixed v1 files. For that diagnostic use
`catalogs::evaluate(Layout::Adaptive, ...)` and only its gated graphs.
Compare with the [fixed trial's clean import](../../src/filesystem/corpus/directories/history.rs)
within each policy. Across policies compare only the file references.
In the [directory trial](../external/filesystem-catalogs.md),
`ColdChecks` pairs actual serial calls per directory
using the page boundaries from the full traversal, not the test oracle.

The [manifest trial](../../src/filesystem/corpus/manifests.rs) reuses that
writer and reader with ordered directories in all three arms. For that case
use `manifests::evaluate(Manifest::Adaptive, ...)` and only its gated
graphs. Choose from the final length and occurrence count **before**
consulting the index cache. Audit the complete ordered leaves across
arms, not root identity across policies. `ColdChecks` pairs actual
cold file metadata calls with flat by network, seed and target. See the
[development run](../external/filesystem-manifests.md).

The [archive runner](../../src/filesystem/corpus/reads.rs) seeds the
publisher from those checked graphs only. Keep the [expected paths](../../src/filesystem/corpus/reads/audit.rs)
out of `Session::fetch`: intersect the range with the complete ordered
part lengths, not a nominal stride. Check the host lookups, simulated
calls and flushed cache. For ordered proofs, select ranks from a full
traversal. Retain the union of the listing and open paths on repeat.
Charge a shared leaf once per read.

For [FSX-16](../external/filesystem-parallel.md), freeze the
[questions](../../src/filesystem/corpus/parallel.rs) and pass only
`combined::replayed` graphs to `reads::measure`. Share one `Plan` across
both widths. `PageSource` gets the current CID and required siblings
from the verified reader, **not** `Access::plan`. The [scheduler](../../src/filesystem/corpus/reads/pages.rs)
drains a wave before admitting another. Reuse the [call meters](../../src/filesystem/corpus/reads/pages/meter.rs)
and `report::page_costs` for FSX-17/18: reconcile actual attempts with
the hook and both senders. Never use per-lookup host deltas on overlapping
calls or count a wave as one object.

For [FSX-17](../external/filesystem-batch.md), use `Schedule::Batch` on
the same plan. The [collector](../../src/filesystem/corpus/reads/pages/batch.rs)
sees only eligible host cache misses from one reader and peer. Close it
before sending, so a retry is a single get. Keep the [frames and publisher](../../src/filesystem/corpus/reads/pages/wire.rs)
inside the simulation. Check the complete reply set before returning raw
slices to the original host futures for verification. Count physical calls
and sender bytes once, but audit every CID against its admitted wave.
The [wire tests](../../src/filesystem/corpus/reads/pages/tests.rs) exercise
both byte limits without relying on a particular page layout.

The [report](../../src/filesystem/corpus/reads/report.rs) keeps the
priming list separate from each target. See the [failure tests](../../src/filesystem/corpus/reads/tests.rs)
and [cross-process comparison](../../tests/sim_cli_e2e/filesystem_read.rs)
with the small fixture. Run the larger cases explicitly:

```sh
cargo test --locked --release -p collective-sim-cli \
  --test sim_cli_e2e filesystem_ -- --ignored
```

The [directory experiment](../external/directory-experiment.md) freezes
[directory questions](../../src/filesystem/corpus/directories.rs) from
the same logical inputs. Extend the filesystem
[layout interface](../../../collective-fs/src/draft/catalog.rs), not
the host or the three-entry history witness. The [gate](../../src/filesystem/corpus/directories/history.rs)
compares complete reachable maps, then passes only metadata to the
[network trials](../../src/filesystem/corpus/directories/network.rs).
Replay the actual edit against its prior root. Check each encode against
the gated batch, not just the new root or the number of writes.
Keep `--layout all` and `--layout prefix` on those same probes. The
[prefix reader](../../../collective-fs/src/draft/catalog/prefix.rs)
selects a hash route only for point proofs. Charge the full scan and
name sort to the first window, including when all pages are cached.
The [process tests](../../tests/sim_cli_e2e/filesystem_read.rs) compare
the paired controls against the unchanged default run.

## Freeze the filesystem trials

The [opt-in gate](../../src/filesystem/corpus/gate.rs) shares [evidence
checks](../../src/evidence.rs) with bootstrap. Load both broadband profiles
once. Keep `Draw` identical for the logical image, independent writer
imports and request schedule. Reuse immutable fixtures, not simulators.
The [paired summaries](./scoring.md#compare-paired-seeds) consume the same
reports that are hashed and optionally saved. See the [commands](../external/filesystem-experiment.md#full-and-protected-runs)
and [miniature tests](../../src/filesystem/corpus/gate/tests.rs); do not
run the protected gate in everyday CI.

For [FSX-18](../external/filesystem-adaptive.md) start at the
[adaptive plan](../../src/filesystem/corpus/gate/adaptive.rs).
`combined::matrix` checks ordered data occurrences across the four Gear
policies. Only the last policy shares its `Plan` across serial, parallel
and batched reads. `Case::Batch` uses 256 repeated parts before the tail
only in this tier. Keep the 32-part FSX-16/17 controls intact.

The [archive](../../src/filesystem/corpus/gate/adaptive/archive.rs)
publishes complete case/profile/seed files without clobbering them.
Separate replay receipts bind fresh byte comparisons to the Full seal.
The [reader](../../src/filesystem/corpus/gate/adaptive/observe/files.rs)
validates every cache phase and derives the endpoints before
[scoring](./scoring.md#adaptive-filesystem-verdict). Run the opt-in Smoke test:

```sh
cargo test --locked --release -p collective-sim-cli --test sim_cli_e2e \
  filesystem_adaptive_smoke -- --ignored
```

## Check costs outside the virtual clock

The opt-in [local benchmark](../external/filesystem-benchmark.md) runs
[one policy per process](../../src/filesystem/corpus/benchmark.rs).
Keep the [process counters](../../src/filesystem/corpus/benchmark/measure.rs)
out of all fixture, control and replay hashes. The [file replay](../../src/filesystem/corpus/benchmark/files.rs)
branches from the last checked edit, not the fresh comparison. The
[catalog replay](../../src/filesystem/corpus/directories/benchmark.rs)
shares `Probe::run` and `Probe::verify` with the simulator. Check the warmup
and every sample before reporting. Only logical source data and independent
buffers sized by access lengths reach [temporary files](../../src/filesystem/corpus/benchmark/disk.rs).

The [FSX-19 plan](../../src/filesystem/corpus/benchmark/fsx19.rs) pins
the Full policy and the local Smoke fixture, including each replayed
control and its history comparisons. [Check resources](../../src/filesystem/corpus/benchmark/fsx19/resources.rs)
before generation and the entire write schedule before I/O. Pass only
the verified length sequences to [cold replay](../../src/filesystem/corpus/benchmark/cold.rs),
which places each lookup in a page-aligned interleaved slot and disables
kernel readahead (`F_RDAHEAD=0` / `POSIX_FADV_RANDOM`) so sequential reads
do not coalesce. Keep counter snapshots outside both clocks; isolate
warmup evidence from the five measured repetitions and handle
`SIGINT`/`SIGTERM` via [cancel](../../src/filesystem/corpus/benchmark/cancel.rs)
so temporary report files unwind cleanly. The optional
[Mac bridge](../../src/filesystem/corpus/benchmark/cold/macos.swift)
controls only the anonymous file and reads this process's I/O counter.
Use `--features macos-cold-io` on macOS to exercise the native probe.
See the [operator guide](../external/filesystem-hardware.md) for what
these signals can establish.

Run the [cross-checks](../../tests/sim_cli_e2e/filesystem_read.rs) explicitly
without hardware thresholds:

```sh
cargo test --locked --release -p collective-sim-cli \
  --bin collective-sim-cli --test sim_cli_e2e benchmark \
  -- --include-ignored --test-threads=1
```

## Follow a shard experiment

- [`experiment`](../../src/experiment/mod.rs) uses the suite loader and
  worker pool but keeps its reports out of the pre-sharding comparator.
  [`args`](../../src/experiment/args.rs) changes one factor at a time.
- [`placement`](../../src/experiment/placement.rs) substitutes fixed
  full-copy assignments for the whole-DAG background loop. A simulated
  provider directory knows which hosts flushed each cut. Discovery is
  held constant, not proposed as a production protocol.
- [`transfer`](../../src/experiment/transfer.rs) uses host admission with
  real descriptor/page requests versus an implicit verified link crawl.
  Both use `GetObject` for payloads. The
  [metadata handler](../../src/experiment/wire.rs) only serves flushed
  experiment blocks. The fixture knows their hashes; a reader must fetch
  or hold the matching bytes before using an index or hint.
- [`report`](../../src/experiment/report.rs) joins actual store and wire
  samples to verified partitions. The [observer](./stage2.md) waits for
  durable index blocks and new retention markers as well as objects for
  experimental edit convergence.

For [filesystem edit costs](../external/filesystem-shards.md), the
[input adapter](../../src/filesystem/corpus/shards/inputs.rs) keeps the
complete graphs from the sizing, tree and directory editors. Check alternate
histories before timing. Only bare roots and verified bytes cross into the
[full-copy driver](../../src/experiment/copies.rs). It uses `Trial::place`
and `Placement::prepare` with no synthetic DAG or scorecard edit.

Step to the first event meeting the copy target and audit the catalog
against the actual stores. Wait out the reserved window even on success.
Keep late repair out of both the deadline result and the [citation
reads](../../src/filesystem/corpus/shards/reads.rs). The [fault tests](../../src/filesystem/corpus/shards/tests.rs)
and [process tests](../../tests/sim_cli_e2e/filesystem_read.rs) check
failed windows, copy evidence, pins and sender totals.

## Follow a shard transfer

[`transfer`](../../src/transfer/mod.rs) runs the [public fixture](../../src/transfer/fixture.rs)
through `Host::admit_shard` with the partition experiment's
[`PointPull`](../../src/experiment/transfer.rs) or
[`PeerShardFetchSource`](../../../collective-host/src/shard_wire/client.rs).
`--pipeline` adds a [two-provider admission](../../../collective-host/src/shard/pipeline.rs)
using one single-peer fetch source per stream. Only the two providers
register handlers. Never move a departure to match progress: a faster
arm can finish before a scheduled loss.

The [audit](../../src/transfer/audit.rs) checks decoded requests against
the remaining inventory and measures overlap of successful pulls. Under
concurrency use [scoped reader counters](../../src/runner/wire.rs) and
each provider's own uplink, not deltas across both streams. Charge
interrupted intake to admission and count sent bytes once, including
bytes still in flight. See the [fault and cancellation tests](../../src/transfer/tests.rs).

The [report](../../src/transfer/report.rs) checks replay before scoring a pair.
The [process test](../../tests/sim_cli_e2e/transfer.rs) reconstructs the
shard and checks wire charges against the [contract](../external/transfer-experiment.md).

## Follow a recovery experiment

[`recovery`](../../src/recovery/mod.rs) fixes both arms to the partition
control. The optional [policy and commit fixture](../../src/recovery/boundary.rs)
uses its own random stream. [Placement](../../src/experiment/placement.rs)
schedules [symbol pulls](../../src/recovery/stripe.rs) alongside full copies.
The catalog holds commitments and locations, not free reconstruction bytes.
Use [flushed snapshots and window counters](../../src/recovery/measure.rs)
and [per-disk charges](../../src/recovery/storage.rs) for diagnostics, never
as inputs to Stage 2 floors. See the [multi-host tests](../../tests/shard_replication_sim/recovery.rs)
and [paired CLI tests](../../tests/sim_cli_e2e/recovery.rs). The separate
[boundary probe](../../src/recovery/measure/tests.rs) measures a cold read
of the policy chain and envelope/commit before and after losing the hot
copy and two source disks. It adds no reads to locked workloads.
