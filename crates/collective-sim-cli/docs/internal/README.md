# `collective-sim-cli` internals

[`main`](../../src/main.rs) dispatches [parsed commands](../../src/cli.rs)
and owns process exit codes. [`config`](../../src/config/mod.rs) validates
scenario and profile JSON and hashes the original file bytes for provenance.
[`json`](../../src/json.rs) preserves exact integer counters and sorts
object keys on output.

## Follow a simulation seed

1. [`suite`](../../src/suite.rs) builds a primary and replay task for each
   scenario, profile, and seed. `run` uses the same worker pool but only one
   pass. Keep each simulator single-threaded and assemble results by task
   index, never completion order.
2. [`runner`](../../src/runner/mod.rs) creates a fresh `collective_sim::Simulator`
   for each pass. Each host context supplies the clock, random streams, child
   task group, transport, and store for `HostCapabilities`. The runner builds
   a `collective_host::Host` and registers its peer handler on that context.
3. [`runner/workload`](../../src/runner/workload.rs) publishes the initial
   edition with the [Stage 1 library fixture](../../src/fixture.rs) or
   [Stage 2 synthetic Merkle DAG](../../src/dag_workload.rs). Seed initial
   holders before starting background replication.
4. Follow the [Stage 2 lifecycle and observer](./stage2.md) through the last
   virtual instant, then the [scoring and comparison path](./scoring.md).

## Preserve replay order

Keep the named ChaCha20 substreams and draw order in `run_single_seed_inner`
and its helpers stable. Register sleep/wake, departures, edits, retirements,
then reads in that order. Even same-time events affect the
[trace fingerprint](../../../collective-sim/src/trace.rs).

Suites compare fingerprints, measurements, safety, and Stage 2 telemetry
between passes. The [cross-process tests](../../tests/sim_cli_e2e/main.rs)
also exercise byte-identical JSON. See the
[suite tests](../../tests/stage2_suites_e2e.rs) for parallel execution and
holdout isolation, and the
[shard replication simulation tests](../../tests/shard_replication_sim.rs)
for ADR 0014 multi-host shard pulls, recovery, safe release, and
control-vs-payload wire splits.

The [living collection tests](../../tests/collection_wire_sim.rs) replay
explicit peer pulls on direct and Tor links, including rollback, proof relay,
rotation and private-pool admission. They audit request and reply bytes
without enabling discovery, `head_discovery_time_s` or new Stage 2 workloads.
