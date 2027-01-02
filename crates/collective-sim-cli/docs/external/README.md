# Using `collective-sim-cli`

Run these commands from the repository root. Use `--help` for the full
[flag reference](../../src/cli.rs) or `--version` for the binary version.

## Run one scenario

```sh
cargo run --locked -p collective-sim-cli -- run \
  --scenario scenarios/smoke/stage1-opening-speed.json \
  --profile scenarios/profiles/direct.json --seeds 1000..=1004
```

`run` requires both file paths and an explicit seed list. Both inputs are
[versioned JSON](../../src/config/mod.rs) (`schema_version: 1`):

- The [scenario](../../../../scenarios/README.md) defines hosts, timing
  windows, a `collection` or `dag` dataset, and reader or lifecycle events.
  See [`ScenarioManifest`](../../src/config/scenario.rs).
- The [link profile](../../../../scenarios/profiles/README.md) supplies
  network settings for each host group (cohort). See
  [`LinkProfileConfig`](../../src/config/profile.rs).

## Run a suite

Suites replay every seed on each profile. Use a suite, not `run`, to produce
a candidate for [`compare`](./reports.md).

The library and synthetic DAG workloads use
[namespaced draft entities](../../../../spec/formats/draft-entity-v0.md)
(`0x82`). Compare against the [matching baselines](../../../../scorecard/baselines/README.md).

| Command | Default scenario directory | Profiles | Fallback seeds |
| --- | --- | --- | --- |
| `smoke` | `scenarios/smoke` | `direct`, `tor` | `1000..=1004` |
| `full` | `scenarios/full` | `direct`, `tor`, `dual` | `10000..=10019` |
| `holdout` | `scenarios/holdout` | `direct`, `tor`, `dual` | `90000..=90019` |

Use `--scenarios-dir` and `--profiles-dir` (default `scenarios/profiles`) to
change input directories. Repeat `--scenario <name>` to select manifest names,
not paths. Suites use the selected manifests' common seeds unless overridden.
Reserve `holdout` for acceptance gates. Its `--extra-seeds` option appends
unseen CI seeds without changing the manifests.

For `run` and suites, `--seeds` accepts comma-separated unique `u64` values
and inclusive ranges. `--seed-set-id` labels the set. `--jobs` runs independent
simulations in parallel (1 to 256 workers, default 1) without changing output.
Stdout is a human summary; use `--output <path>` for a
[JSON scorecard](./reports.md). For permanent snapshots and the Markdown
ledger, see [`record` and `history`](./milestones.md).

To inspect a measure before it has a floor, use the separate
[`product-evidence` commands](./reports.md#opt-in-product-evidence).
Choose the synthetic example, [upload fairness by cohort](./fairness-experiment.md#score-fairness-by-cohort),
[file access and load across two homes](./personal-web-experiment.md#verify-file-access-across-two-homes),
[read losses and isolation](./resilience-experiment.md#score-the-pairs),
[retained access after revocation](./reports.md#retained-access-and-revocation),
[simulated reader linkability](./reports.md#simulated-reader-linkability),
[holder links or publisher origins](./reports.md#simulated-holders-and-publishers),
[snapshot switching](./membership-experiment.md#compare-revisions) or the
installed CLI visits for [one](../../../../scenarios/walkthrough/README.md#run-the-installed-preview)
or [two collections](../../../../scenarios/walkthrough/README.md#compare-two-collections).
The separate [trial forms](../../../../scenarios/walkthrough/trials.md)
are for human facilitators. None runs a scorecard suite.
[`./tools/check`](../../../../tools/check) uses the separate
[PR product check](./reports.md#pr-product-evidence) inside the Smoke budget.

## Supplemental runs

These commands produce separate reports, never inputs to `compare`:

- [`library-replay`](#replay-the-library-fixtures) reopens the same book
  through public and keyed references.
- [`recipient-experiment`](./recipient-experiment.md) compares post-quantum
  and hybrid grants for up to 1,000 initial readers. Enable `recipient-trial`.
  Use `--benchmark` for separate local measurements, not simulation.
- [`traffic-experiment`](./traffic-experiment.md) separates reads, placement,
  edits, maintenance, discovery and inventory in the Stage 2 smoke workload.
  Compare bytes sent with the bandwidth charged to honest hosts.
- [`fairness-experiment`](./fairness-experiment.md) shows each host's
  capacity, time online, bytes sent, storage peaks and pin outcomes.
  Its optional JSON supports rolling windows between any two instants.
- [`resilience-experiment`](./resilience-experiment.md) repeats the same
  reads, edit and departure with and without service interruptions,
  invalid or missing replies and a shared provider outage.
- [`storage-experiment`](./storage-experiment.md) shows how much durable
  storage goes to current content, older editions and overhead on each
  simulated disk and across the community.
- [`hosting-breakdown`](../../../../scorecard/records/he-06/README.md#run-the-comparison)
  joins the traffic, storage, replica and repair observations on matched
  18-hour workloads. Screen timing, coordination and inventory separately.
- [`hosting-experiment`](./hosting-experiment.md) varies content, object
  count, peers and time independently. Compare measured storage and traffic
  with predictions for two reserved 3 MiB cases and see which cases cannot run.
- [`scale-experiment`](./scale-experiment.md) checks cost predictions
  against those exact runs. Separately, measure sparse reads from a 1 TiB
  logical archive, among 10,000 peers or over 90 days.
- [`personal-web-experiment`](./personal-web-experiment.md) checks whether
  two homes have room for Sam's five collections. Compare 30-day plans,
  sampled reads and a small end-to-end recovery without pricing a terabyte.
- [`publication-experiment`](./publication-experiment.md) compares two
  approved blog releases with and without a separate history of local saves.
  It checks what readers can see and measures storage, recovery and traffic.
- [`catch-up-experiment`](./catch-up-experiment.md) reopens a blog after
  one or 90 days. Compare a fixed citation, following on use and fetching
  every missed public tree, including when some evidence or files are gone.
- [`content-encryption-experiment`](./content-encryption-experiment.md)
  pairs experiment-only CTX and AEGIS-256 with public v1 for synthetic
  imports, reads and edits. Use `--local` for processor and memory costs
  instead of simulated traffic. Neither crate has passed the audit gate.
- [`dpc-experiment`](./dpc-experiment.md) combines compression, CTX and
  recipient envelopes on the personal web. Enable `dpc-trial` for resumable
  paired runs through repair and offline recovery. Use `--local --arm <id>`
  to measure one configuration per process. The [implementation check](./dpc-implementation-path.md)
  compares draft bytes with Node.js, Go and published X-Wing vectors.
  No private profile qualifies for durable use.
- [`bootstrap-experiment`](./bootstrap-experiment.md) compares how often
  readers verify a page after publisher loss. Its separate
  [acceptance gate](./bootstrap-experiment.md#freeze-and-check-the-candidate)
  requires a frozen Full result before running Holdout.
- [`reconnect-experiment`](./reconnect-experiment.md) measures whether a
  returning laptop verifies the intended service after a move or key change.
  Add [`--audit`](./reconnect-experiment.md#audit-every-scoped-emission) to
  check every attempt and run the [bounded privacy fixture](./reconnect-experiment.md#bounded-privacy-fixture)
  for several roles sharing one machine.
- [`filesystem-read`](./filesystem-read.md) measures listing a directory,
  opening a file and reading it again from cache.
- [`membership-experiment`](./membership-experiment.md) compares eight
  slots with a temporary catalog under idle, concurrent and faulted reads.
  Use `full` for 20 seeds through 10,000 verified joins.
- [`membership-benchmark`](./membership-benchmark.md) measures the real
  eight-slot reader and catalog on Linux or macOS. Use a separate
  `membership-trial` release build, not an installed preview.
- [`share-experiment`](./share-experiment.md) compares one owner with
  isolated owners of the same snapshots. Add `--loopback` for real
  memory costs and withdrawal times with stalled readers.
- [`filesystem-corpus`](./filesystem-corpus.md) generates public archives,
  edit histories and expected answers. Use [`--memberships`](./filesystem-corpus.md#many-snapshots-few-active-reads)
  for many independent snapshots, not many names in one directory.
  Use [the history case](./filesystem-corpus.md#testing-history-independence)
  to check public snapshot identity, [fill](./filesystem-corpus.md#measuring-file-edits)
  to compare editing and publication costs, [chunks](./filesystem-corpus.md#comparing-content-defined-cuts)
  to see when an insertion stops changing downstream file parts or
  [hybrid](./filesystem-corpus.md#incremental-rechunking) to measure how much
  of a file the publisher actually rescans.
- [`filesystem-experiment`](./filesystem-experiment.md) measures the same
  requests from an empty cache, after listing and with all needed objects
  retained. Use [`--case personal-web`](./filesystem-experiment.md#personal-web)
  or `personal-web-tiny` for blog edits, photos, music and video on the flat
  control. Pass [`--case sizes`](./filesystem-sizes.md) here or to
  `filesystem-corpus` to compare inline cutoffs and chunk targets.
  Pass [`--case trees`](./filesystem-trees.md) here or to
  `filesystem-corpus` to compare file indexes over identical data leaves.
  Use [`--case combined`](./filesystem-experiment.md#combined-public-tree)
  to check one mixed public tree against the flat control.
  Use [`--case catalogs`](./filesystem-catalogs.md) here or in
  `filesystem-corpus` to page only directories above 256 names.
  Use [`--case manifests`](./filesystem-manifests.md) here or in
  `filesystem-corpus` to switch between inline bytes, a flat list and
  an index on the same ordered data leaves.
  Use [`--case parallel`](./filesystem-parallel.md) in `filesystem-experiment`
  to overlap independent index requests without changing the layout.
  Use [`--case batch`](./filesystem-batch.md) to compare those schedules
  with one bounded request for up to four missing pages.
  The separate [Full and protected runs](./filesystem-experiment.md#full-and-protected-runs)
  cover both sweeps, the composition, directories and all five filesystem
  shard factors.
  Use [`filesystem-experiment adaptive`](./filesystem-adaptive.md) for
  FSX-18. Collect resumable observations, then check and render the
  combined layout and retrieval verdicts without rerunning simulations.
- [`directory-experiment`](./directory-experiment.md) pairs directory
  proofs, listing windows and edits on flat and ordered public catalogs.
  Add `--layout all` to compare a hash-prefix index on the same inputs.
- [`filesystem-benchmark`](./filesystem-benchmark.md) measures one file or
  directory layout per process on declared hardware. It uses generated
  public data and temporary files, not the network or a disk object store.
  For matched Mac and Raspberry Pi runs, use the
  [FSX-19 runbook and report template](./filesystem-hardware.md).
- [`mount-benchmark`](./mount-benchmark.md) prepares the personal web
  and scores a separate Linux trial against the ordinary verified reader.
  Neither operation mounts anything. Native verification is pending.
- [`compression-experiment`](./compression-experiment.md) compares leaving
  content alone with adaptive Zstandard, LZ4 and Brotli on the same personal
  web. Enable `compression-trial` for this command and its in-memory
  `filesystem-benchmark` cases.
- [`filesystem-shard-experiment`](./filesystem-shards.md) varies one file
  or directory layout choice and measures edit propagation, publisher loss,
  repair and verified rereads on fixed full-copy placement.
- [`replica-experiment`](./replica-experiment.md) measures how long the
  ordinary Stage 2 replication loop keeps too few or extra copies and
  which copies a contributor can reach.
- [`repair-experiment`](./repair-experiment.md) shows what led a host to
  fetch a copy, how many copies already existed and what the transfer
  and extra storage cost.
- [`coordination-experiment`](./coordination-experiment.md) compares
  independent repairs with waiting, a preferred volunteer and short-lived
  repair offers. Follow the replacement when the first volunteer leaves.
- [`inventory-experiment`](./inventory-experiment.md) measures which
  identifiers recur in individual probes before testing a bounded batch
  on the same one-root and 16-root catalogs.
- [`absence-experiment`](./absence-experiment.md) measures what a volunteer
  could save by distinguishing sleep from loss, and what happens when a
  second disk fails before the first wakes. [HE-13 keeps the current loop](./absence-experiment.md#he-13-keep-a-as-the-reference)
  as the reference for later comparisons.
- [`sensitivity-experiment`](./sensitivity-experiment.md) changes one
  link or timer setting at a time. Separate earlier flushes from extra
  copies still on disk after a laptop returns.
- [`calendar-experiment`](./calendar-experiment.md) replays 90 synthetic
  days of sleep, returns, outages and disk loss. Resume a long run at
  the first unfinished scenario, profile and seed.
- [`population-experiment`](./population-experiment.md) compares ten
  schedules for the same households, offices and volunteers. Separate
  local uptime, reachable capacity and verified replies.
- [`shard-experiment`](./shard-experiments.md) pairs partition, index and
  routing trials.
- [`transfer-experiment`](./transfer-experiment.md) compares individual
  object requests and one active shard stream as providers leave.
  Add `--pipeline` to compare two concurrent providers on the same inputs.
- [`recovery-experiment`](./recovery-experiments.md) compares full-copy
  and hybrid storage on fixed cuts.

## Replay the library fixtures

```sh
cargo run --locked -q -p collective-sim-cli -- library-replay \
  --seeds 1000 --output "$TMPDIR/library.json"
```

The reader verifies pages 7, 8 and 9 of *Town History* from two
[fixed citations](../../../../spec/vectors/draft-namespaced-library-v0/README.md).
`public` and `keyed` use the
[library namespace](../../../../spec/formats/draft-namespaced-library-v0.md).
The keys are public test inputs, not protection for real data.

Omit `--seeds` for all five seeds (`1000..=1004`). Each runs twice on
both direct and simulated Tor broadband links. A content, path or trace
disagreement fails the command. Stdout shows the root content identifiers
(CIDs). The optional `library_replay` JSON lists each run's profile,
profile hash, seed, trace fingerprint and `paths` by case. Each path gives
the verified catalog, book and three page CIDs in reading order, including
the repeat.

## Exit codes

The [entrypoint](../../src/main.rs) writes errors to stderr. Check the exit
code even if a report was written.

- `0`: Success, including help and version.
- `1`: Input file, execution, or output error; failed safety, replay, or
  comparison checks; or `history --check` drift.
- `2`: Command-line parsing error, such as a missing flag or duplicate seed.
