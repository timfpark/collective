# collective-sim-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-fs`, `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`, `collective-host`,
  `collective-sim`

## Responsibility

`collective-sim-cli` wires [`collective-host`](../collective-host/README.md)
into [`collective-sim`](../collective-sim/README.md) to run real host code in
[deterministic simulations](../../docs/adrs/0005-deterministic-simulated-network.md).
Neither implementation depends on the other
([ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

It runs library and Merkle DAG workloads, compares opening speed, durability,
hosting cost, and edit cost against
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)
baselines, and records scorecard milestones. The separate
[product evidence commands](./docs/external/reports.md#opt-in-product-evidence)
measure [upload fairness](./docs/external/fairness-experiment.md#score-fairness-by-cohort),
[file access across two homes](./docs/external/personal-web-experiment.md#verify-file-access-across-two-homes)
and [service losses by cohort](./docs/external/resilience-experiment.md#score-the-pairs),
check [retained access after revocation](./docs/external/reports.md#retained-access-and-revocation)
and report simulated privacy separately for
[readers](./docs/external/reports.md#simulated-reader-linkability),
[holders and publishers](./docs/external/reports.md#simulated-holders-and-publishers).
They also collect advisory results from the installed CLI walkthrough.
Opt-in
[public and keyed library reads](./docs/external/README.md#replay-the-library-fixtures),
[offline recipient envelopes](./docs/external/recipient-experiment.md),
[traffic attribution](./docs/external/traffic-experiment.md),
[per-host capacity and sender load](./docs/external/fairness-experiment.md),
[paired clean and degraded service](./docs/external/resilience-experiment.md),
[durable storage breakdowns](./docs/external/storage-experiment.md),
[hosting costs at different scales](./docs/external/hosting-experiment.md),
[cost calibration and sparse reads at scale](./docs/external/scale-experiment.md),
[Sam's personal web across two homes](./docs/external/personal-web-experiment.md),
[separate blog publication history](./docs/external/publication-experiment.md),
[catching up after an absence](./docs/external/catch-up-experiment.md),
[first-peer searches](./docs/external/bootstrap-experiment.md),
[verified reconnects and scoped traffic audits](./docs/external/reconnect-experiment.md),
[filesystem reads](./docs/external/filesystem-read.md),
[whole-DAG replica timelines](./docs/external/replica-experiment.md),
[repair decisions and costs](./docs/external/repair-experiment.md),
[competing repairs](./docs/external/coordination-experiment.md),
[checking many roots at once](./docs/external/inventory-experiment.md),
[sleep versus permanent loss](./docs/external/absence-experiment.md),
[transport sensitivity](./docs/external/sensitivity-experiment.md),
[90-day sleep and return schedules](./docs/external/calendar-experiment.md),
[shared outages and available capacity](./docs/external/population-experiment.md),
[partition experiments](./docs/external/shard-experiments.md),
[shard transfers](./docs/external/transfer-experiment.md), and
[paired recovery experiments](./docs/external/recovery-experiments.md)
use the same simulator but produce separate, non-scorecard reports.
The [public archive corpus](./docs/external/filesystem-corpus.md) generates
shared filesystem inputs, checks the draft reader, compares fixed and
content-defined file cuts and tests whether [incremental edits](./docs/external/filesystem-corpus.md#incremental-rechunking)
publish the same snapshot as a clean import.
Its [membership fixtures](./docs/external/filesystem-corpus.md#many-snapshots-few-active-reads)
vary the number of distinct snapshots independently of active reads.
The [membership experiment](./docs/external/membership-experiment.md)
replays them against the temporary catalog and an eight-slot control.
The [machine companion](./docs/external/membership-benchmark.md) measures
both real owners in separate processes over loopback.
The [independent-share experiment](./docs/external/share-experiment.md)
measures idle owners and withdrawal under load, separating real loopback
processes from the simulated grant model.
The [archive experiment](./docs/external/filesystem-experiment.md) measures
those reads before and after browsing and with the data retained. Its
[personal web cases](./docs/external/filesystem-experiment.md#personal-web)
replay blog edits, album browsing, music playback and video seeks. The
[mount companion](./docs/external/mount-benchmark.md) exports those
questions and checks a separate trial report without linking a driver. The
[compression trial](./docs/external/compression-experiment.md) replays
those cases and generated encoded media with three adaptive writers
and an uncompressed control. The
[sizing comparison](./docs/external/filesystem-sizes.md) varies inline
cutoffs and chunk targets. The [file index comparison](./docs/external/filesystem-trees.md)
keeps the data leaves fixed across layouts. The
[directory experiment](./docs/external/directory-experiment.md) compares
flat, ordered and hash-prefix catalogs without opening any files. The
[adaptive comparison](./docs/external/filesystem-catalogs.md) pages
only directories that outgrow the flat format. The
[combined case](./docs/external/filesystem-experiment.md#combined-public-tree)
checks ordered directories with both inline and indexed files. The
[manifest comparison](./docs/external/filesystem-manifests.md) keeps
those directories and data cuts fixed while files grow and shrink.
The [page read trial](./docs/external/filesystem-parallel.md) compares
one and four concurrent requests for the same objects. The
[batch trial](./docs/external/filesystem-batch.md) sends several missing
page identifiers in one simulated request on that same archive. The
[adaptive evaluation](./docs/external/filesystem-adaptive.md) checks
both layout changes together before judging retrieval on a fixed graph. The
[filesystem shard experiment](./docs/external/filesystem-shards.md) measures
how many bytes and how much time it takes to preserve those edits. A
separate [local benchmark](./docs/external/filesystem-benchmark.md) checks
CPU, memory and temporary I/O costs that virtual time cannot measure.
The [content encryption trial](./docs/external/content-encryption-experiment.md)
measures experiment-only CTX and AEGIS-256 against uncompressed public v1.
Neither private implementation has qualified for durable use.
The [combined trial](./docs/external/dpc-experiment.md) measures the
personal web with compression, CTX and offline grants through publisher
loss, repair and recovery.

- [CLI commands, inputs, reports, and exit codes](./docs/external/README.md)
- [Module map and implementation invariants](./docs/internal/README.md)
