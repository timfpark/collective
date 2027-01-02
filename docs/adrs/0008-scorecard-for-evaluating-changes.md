---
title: Scorecard for evaluating network and storage changes
description: How Collective defines, computes, stores, and compares eight user-visible dimensions across simulated and real-machine evaluations.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - scorecard
  - simulation
  - metrics
  - benchmarks
  - evaluation
estimated_reading_time: 26
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Status: Accepted; amended 2026-12-30 by
[ADR 0034](./0034-qualifying-scorecard-dimensions.md)

Judge every protocol, storage, sharding, routing, placement, replication,
fairness, and abuse-defense change in Collective against an **eight-dimension
user-visible scorecard** rather than intuition or isolated benchmarks:

1. **Keep all eight dimensions separate — never collapse them into one
   composite number.** The eight dimensions are **opening speed**,
   **durability**, **hosting cost**, **edit cost**, **fairness**, **attack
   survival**, **privacy**, and **ease of use**. Because dimensions trade off
   against one another (for example, Tor improves privacy while slowing reads),
   changes follow **constrained multi-objective improvement**: at least one
   dimension improves reliably (or stays neutral while reducing complexity),
   **no** active dimension breaches its **floor** (a hard minimum quality bar),
   **no** zero-tolerance safety invariant fails, and any non-floor regression is
   documented explicitly as an accepted trade-off.
2. **Roll out in four stages and record baselines before setting thresholds.**
   Begin reporting opening speed on every pull request (PR) once a small
   in-memory collection runs, then widen in stages to edits and departures,
   fairness/attacks/privacy, and the user walkthrough. Commit the simplest
   end-to-end **baseline** first, then ratify **targets** (when a measure is
   good enough) and **floors** (which no change may drop below) before tuning.
   Never mix a scenario or simulator re-baseline with a protocol change in the
   same PR.
3. **Evaluate across three scenario tiers, direct and Tor-like link profiles,
   paired seeds, and holdouts.** Run a fast **PR smoke suite** (`n = 5` paired
   seeds, at most 2 minutes) on every PR, a **Full ADR suite** (`n = 20` paired
   seeds) before accepting an ADR, and a separated **Holdout suite** (`n = 10`
   to `20` disjoint seeds over unseen conditions, kept out of everyday tuning)
   as a pre-acceptance gate against human and coding-agent overfitting. Run
   every network scenario under **both** direct and Tor-like link profiles
   ([ADR 0005](./0005-deterministic-simulated-network.md)) with separate
   baselines, targets, and floors — never averaged together.
4. **Store versioned canonical JSON baselines and pair simulated scores with
   non-simulated checks.** Keep scenario configs and profiles under
   `scenarios/` (per
   [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) and commit
   small canonical JSON thresholds, authoritative baselines, and accepted ADR
   comparison snapshots under `scorecard/`; keep per-PR raw run outputs as
   ephemeral CI artifacts with automated Markdown diff tables. Record
   **non-simulated measures** — real-machine CPU/disk benchmarks, live TCP and
   Tor calibration runs, human usability trials, and independent security
   reviews — as first-class companions alongside simulated scores.

**Scope and exceptions.** This governs all architectural and code changes
affecting Collective's storage, filesystem, versioning, networking, and
simulation subsystems once the relevant scorecard stage is active.
Documentation-only edits, developer tooling changes, and pure refactors that do
not alter host behavior or wire/storage logic need only pass the PR smoke suite
(when code changes are present). No simulator or scorecard implementation
exists yet; this record establishes the evaluation contract before code is
written. Concrete threat-model assumptions, user walkthrough commands, and
protocol or storage algorithms are separate decisions.

*ADR 0034 replaces joint activation in Stages 3 and 4 with separate
evidence and human qualification for each dimension. Keep Stage 2,
its floors, safety checks, replay and the combined PR Smoke budget.
The measurement definitions and protected acceptance rules below stand.*

## Why Collective needs a scorecard before protocol work

In the
[library example](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline),
hundreds of branch libraries share a 50 TB archive on ordinary machines
while readers open cited pages, volunteers publish corrections, branches
depart permanently, and
dishonest peers try to corrupt or trace traffic. Nearly every consequential
protocol choice helps one goal while straining another:

- Higher replication improves durability after departures, but increases
  hosting storage and edit propagation traffic.
- Routing reads over Tor hides reader network locations and crosses **network
  address translation (NAT)**, but adds circuit-setup and round-trip latency.
- Content-defined sharding limits the blast radius of a single-page correction,
  but creates uneven shard sizes and more complex placement logic.
- Aggressive peer banning resists floods, but risks cutting off honest branches
  on lossy mobile connections.

Without unambiguous metric definitions, locked baselines, paired seeds, and
holdouts *before* implementation starts, early PRs cannot be compared across
time, and contributors or coding agents can over-tune one micro-benchmark while
silently breaking durability, fairness, or privacy.

### Why measures stay separate

Collective never collapses the eight dimensions into one weighted score:

- **Arbitrary weights conceal engineering judgments.** Milliseconds of read
  latency, percentage points of permanent data loss, hosting gigabytes, and
  observer traceability have no natural conversion rate. Tweaking a weight can
  flip which protocol "wins" without improving user experience.
- **Averages hide catastrophic regressions.** A weighted composite lets a 40%
  latency win mask a 1% permanent data loss or an overloaded branch uplink.
- **Trade-offs must stay visible.** Collective evaluates the **Pareto
  frontier** (operating points where improving one dimension requires accepting
  a documented shift in another) separately across direct and Tor profiles.

### Constrained multi-objective keep-or-reject rule

Every candidate change passes four ordered gates against the locked baseline:

1. **Zero-tolerance safety invariants hold on 100% of seeds.** Zero tampered or
   malformed bytes pass **content identifier (CID)** checks
   ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
   [ADR 0006](./0006-transport-independent-service-interfaces.md)), no honest
   host exceeds its configured storage budget or evicts user-pinned local data
   under storage pressure
   ([ADR 0001](./0001-decentralized-local-first-storage.md)), duplicate
   same-seed runs produce bit-identical trace fingerprints
   ([ADR 0005](./0005-deterministic-simulated-network.md)), and — once
   encryption and read access control activate
   ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) —
   zero unauthorized or revoked readers decrypt post-revocation edits and zero
   readers accept confidentiality downgrades (`ObjectRef::Keyed` referencing
   `encryption = none`).
2. **Every active floor holds across required profiles and tiers.** No active
   metric under either `direct` or `tor` may breach its floor. A floor breach
   **rejects** the change — either refine the design so it stays above the
   floor, or open a separate, explicitly justified governance change to revise
   the floor.
3. **Target improvement is statistically real, not noise.** On paired identical
   seeds, the intended dimension must clear both statistical significance and a
   minimum practical effect size (unless the PR is a simplification or refactor
   aiming for neutral scores).
4. **Non-floor trade-offs are disclosed explicitly.** If dimension A improves
   while dimension B worsens yet stays **above its floor**, the change is
   eligible to merge only if the PR or ADR records the exact shift and why the
   new trade-off better serves [Collective's goals](../../README.md#our-goals).

## The eight scorecard dimensions

### Shared measurement conventions

Six shared rules ensure two independent scorer implementations compute
identical numbers from any simulation run:

- **Integer raw measurements.** Machine-readable outputs record exact unsigned
  integer nanoseconds (`ns`, from ADR 0005's monotonic virtual clock), bytes,
  and counts alongside derived display units (`ms`, `s`, `GB`, `%`), avoiding
  cross-CPU floating-point drift.
- **Decimal gigabytes for display ratios.** `1 GB = 10^9 bytes` and
  `1 MB = 10^6 bytes`, matching disk and ISP link specifications (50 TB
  collection, 500 GB branch, 15 Mbps uplink). Raw byte counts stay exact in
  JSON.
- **Nearest-rank percentiles.** A **percentile** (`p50` median, `p95` slowest
  5%, `p10`, `p90`) summarizes a distribution without distortion from single
  outliers. For `N` values sorted ascending `x[1] <= ... <= x[N]` and `p` in
  `(0, 100]`, nearest-rank selects `x[ceil((p / 100) * N)]` — deterministic,
  exact, and interpolation-free.
- **Useful dataset size (`U_corpus`).** Define `U_corpus` as the total logical
  plaintext file bytes of the scenario's active retained corpus *before*
  Collective's object framing, link lists, encryption padding, shard indexes,
  and replication copies. When a scenario retains multiple editions (such as
  cited edition `R1` and corrected edition `R2`), `U_corpus` counts the initial
  edition's logical file bytes plus only net-new logical bytes added or altered
  by later editions — never multiplying by the edition count. When a scenario
  explicitly retires an earlier edition (for example, dropping `R1` after eager
  revocation per
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
  logical bytes unique to the retired edition leave `U_corpus` after the
  scenario's reclamation grace period so uncollected orphaned bytes remain
  visible in hosting cost. That keeps both retained-citation overhead
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)) and garbage
  collection lag visible rather than diluted by an inflated denominator.
- **Warmup versus steady-state windows.** Scenarios with ongoing traffic
  separate an explicit warmup `[0, t_warm)` (initial publish and bootstrap)
  from the steady-state measurement window `[t_warm, t_end]`.
- **Honest-host denominators.** In adversarial scenarios, all operational
  numerators and denominators aggregate strictly over **honest hosts** so
  hostile clusters cannot distort scores with fake reads or inflated storage.

### Overview of dimensions

| Dimension | User question | Primary metrics | Units | Better | Stage | Source |
| --- | --- | --- | --- | --- | --- | --- |
| **1. Opening speed** | Does it open quickly? | `ttfp_p50_ms`, `ttfp_p95_ms`, `read_success_rate`, `read_bandwidth_amplification` | `ms`, `ms`, `%`, `ratio` | Lower, lower, higher, lower | Stage 1 | Simulator (+ live calibration) |
| **2. Durability** | Will it still be there? | `data_loss_fraction`, `recovery_time_s`, `time_below_k2_s` | `%`, `s`, `s` | Lower, lower, lower | Stage 2 | Simulator |
| **3. Hosting cost** | What does hosting cost me? | `storage_gb_per_useful_gb`, `traffic_gb_per_useful_gb` (`.../day`) | `GB/GB`, `GB/GB(/day)` | Lower, lower | Stage 2 | Simulator (+ real CPU/disk) |
| **4. Edit cost** | What does an edit cost? | `shards_changed_per_edit`, `bytes_sent_per_edit`, `edit_propagation_time_s` | `count`, `bytes`, `s` | Lower, lower, lower | Stage 2 | Simulator |
| **5. Fairness** | Is it fair? | `capacity_share_p10`, `capacity_share_p90`, `busiest_uplink_utilization`, `peak_window_uplink_utilization`, `busiest_capacity_adjusted_share` | `multiplier`, `multiplier`, `%`, `%`, `multiplier` | Closer to `1.0x`, lower, lower, lower | Stage 3 | Simulator |
| **6. Attack survival** | Does it survive attack? | Paired degradation vector across Dimensions 1–5 + `worst_cohort_read_success_delta`, `honest_peer_isolation_rate`, `corrupt_accepted_count` | `multiplier` / `pp`, `pp`, `%`, `count` | Closer to `1.0x` / `0 pp`, closer to `0 pp`, lower, `0` | Stage 3 | Simulator |
| **7. Privacy** | Is it private? | `remote_read_traceability_rate` (+ `median_anonymity_set`) | `%` (`count`) | Lower (higher) | Stage 3 | Simulator + security review |
| **8. Ease of use** | Is it easy? | `install_to_first_page_steps`, `human_ttfp_p50_s`, `human_completion_rate` | `count`, `s`, `%` | Lower, lower, higher | Stage 4 | Scripted check + human trials |

### 1. Opening speed

Measures how fast and reliably a reader opens and cryptographically verifies a
page from a cited edition.

- **Timer boundaries.** Starts when an honest reader invokes the local read API
  for a target page (or the first `64 KiB` verified prefix of a multi-page
  file) under a trusted root `R`. Scenarios specify cold `LocalStore` (holding
  only `R`) or warm cache (logging `local_hit_rate` diagnostically). Stops only
  when the reader has received, decoded, and CID-verified the entire path from
  `R` down to the complete requested page bytes
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
  [ADR 0003](./0003-storage-objects-and-application-entities.md)).
- **Formulas:**
  - `read_success_rate = verified_complete_reads / eligible_read_attempts`
    (reported as `%`).
  - `ttfp_p50_ms` and `ttfp_p95_ms`: nearest-rank 50th and 95th percentiles of
    elapsed virtual time (`ms`) across `verified_complete_reads` (with
    `ttfp_p99_ms` logged diagnostically on Full ADR and Holdout suites to catch
    multi-file browsing tails).
  - `read_bandwidth_amplification = total_honest_read_wire_bytes /
    verified_useful_read_bytes` (ratio `>= 1.0`, lower is better): total
    `PeerTransport` bytes (`tx + rx`) spent by honest readers across all
    eligible remote read attempts — including retries, speculative parallel
    hedges, Merkle-path fetches, and aborted/failed attempts — divided by
    plaintext bytes delivered by completed remote reads (`null` /
    `UNMEASURABLE` when zero remote reads complete). This prevents racing many
    peers in parallel to win `ttfp_p95_ms` while barely moving community-wide
    `traffic_gb_per_useful_gb` on a large corpus.
- **Edge cases and staged expansions:**
  - *End-of-run truncation:* Count only read attempts initiated at least
    `T_read_max` (the scenario's read timeout deadline) before `t_end`.
  - *Partial reads:* Obtaining only `R` and book metadata `B1`, or only part of
    a multi-block page, counts strictly as a **failed read** — never partial
    success credit.
  - *Failed-read latency censoring:* Percentiles run over completed reads so
    values stay interpretable in milliseconds, guarded by two rules against
    failing slow reads early: (1) `read_success_rate` has its own floor, and
    (2) any percentile `pX` is marked `censored: true` whenever
    `read_success_rate < X / 100` (e.g., `< 95%` for `p95`, `< 50%` for `p50`).
    Zero completed reads sets latency to `null` (`UNMEASURABLE`) and fails
    every latency floor automatically.
  - *Offline local-first reads:* Dedicated offline scenarios assert retained
    pages succeed with `0` peer bytes and unretained pages return
    `UnavailableLocally`
    ([ADR 0001](./0001-decentralized-local-first-storage.md),
    [ADR 0006](./0006-transport-independent-service-interfaces.md)); those are
    correctness checks, not network read failures.
  - *Staged bulk & filesystem workloads:* Once bulk streaming
    ([ADR 0006](./0006-transport-independent-service-interfaces.md)) and
    filesystem directory mounting land, extend Opening Speed scenarios with a
    sustained bulk-read / offline-pinning workload (`bulk_throughput_mbps_p50`,
    `bulk_completion_rate`) and multi-entry directory-traversal latency checks,
    plus a cold-start newcomer join scenario measuring time from bootstrap to
    first verified remote read.

### 2. Durability

Measures whether a community's collection survives major host departures and
how quickly surviving branches rebuild target redundancy.

- **Departure and repair horizon.** From a converged collection, the scenario
  permanently deletes a configured share of hosts and their storage at
  `t_depart` (for example, 30% leaving simultaneously, including the original
  publisher in designated scenarios per
  [ADR 0001](./0001-decentralized-local-first-storage.md)), or injects
  sustained permanent churn. Surviving honest hosts have repair horizon
  `W_repair` (e.g., 24 or 72 virtual hours) to restore `k_target` durable
  flushed copies on distinct surviving honest hosts (default `k = 3`, capped at
  what aggregate surviving honest storage budgets can physically hold).
- **Formulas:**
  - `data_loss_fraction`: evaluated at `t_depart + W_repair` over the union of
    **flushed durable** `LocalStore` state across surviving honest hosts:

    ```text
    data_loss_fraction = 1 - (verifiable_surviving_bytes / pre_depart_bytes)
    ```

    Here `pre_depart_bytes` sums logical file bytes across all retained
    editions declared in the scenario manifest (rejecting `0` as invalid). A
    file or page survives **only if** every object along its Merkle path from
    its retained root `R` down to every content block exists in that union: per
    [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md), if all
    copies of book object `B1` are lost, surviving page bytes `P1` cannot prove
    their place in `R1` and count as **lost**.
  - `recovery_time_s = t_restored - t_depart` (virtual seconds), where
    `t_restored` is the first instant at or before `t_depart + W_repair` when
    100% of surviving recoverable objects hold at least `k_target` flushed
    copies on distinct honest hosts without later dropping below `k_target`
    from non-departure actions such as premature deletion.
  - `time_below_k2_s = t_safe_k2 - t_depart` (virtual seconds), where
    `t_safe_k2` is the first instant at or before `t_depart + W_repair` when
    100% of surviving recoverable objects hold at least `2` flushed copies on
    distinct honest hosts without later dropping below `2` from non-departure
    actions (`0` if no surviving recoverable object ever fell to a single
    copy; `null` if unrecovered by `t_depart + W_repair`, failing any
    `time_below_k2_s` floor). Tracking single-copy exposure separately rewards
    rarest-first repair that clears double-failure risk quickly rather than
    leaving single-copy objects vulnerable until `k_target` finishes.
- **Edge cases and scenario pairing:**
  - *Unrecovered redundancy:* If `k_target` is not reached by
    `t_depart + W_repair`, record `recovery_time_s = null`,
    `recovery_completed = false`, and diagnostic `unrestored_object_fraction`,
    automatically failing any `recovery_time_s` floor.
  - *Recovery after permanent loss:* When `data_loss_fraction > 0`, measure
    `recovery_time_s` and `time_below_k2_s` over the surviving recoverable
    subset tagged `recovery_scope = "partial_after_loss"` while the
    `data_loss_fraction` floor independently catches the loss.
  - *Temporary outages (sleeping laptops):* Pair permanent-departure scenarios
    with diurnal / sleeping-laptop temporary-outage scenarios
    ([ADR 0005](./0005-deterministic-simulated-network.md)) so repair
    heuristics cannot game `recovery_time_s` by triggering unnecessary
    re-replication storms whenever ordinary hosts go offline temporarily
    (caught immediately by `traffic_gb_per_useful_gb` in the sleep scenario).
  - *Volatile writes:* Unflushed in-memory copies never count toward survival
    or `k_target` ([ADR 0005](./0005-deterministic-simulated-network.md)).

### 3. Hosting cost

Measures community storage and network bandwidth spent per useful gigabyte.

- **Formulas:**
  - `storage_gb_per_useful_gb`: time-weighted mean over `[t_warm, t_end]` of
    total **durable bytes** in `LocalStore` across all honest hosts (including
    object payloads, link lists, shard indexes, and local persistence metadata
    so metadata bloat cannot hide), divided by `U_corpus`. For example, 3x
    replication plus 10% framing and retained-edition overhead scores
    `3.30 GB/useful GB`.
  - `traffic_gb_per_useful_gb`: total wire bytes sent **plus** received across
    `PeerTransport` by all honest hosts over `[t_warm, t_end]`
    (`sum_h(tx_h + rx_h) / U_corpus`), counting both directions at honest host
    interfaces so each host's full bandwidth bill — including inbound traffic
    from hostile flooders — is accounted for (`egress` and `ingress` also
    appear separately in JSON).
  - `traffic_gb_per_useful_gb_per_day = traffic_gb_per_useful_gb / window_days`
    for steady-state scenarios (`window_days >= 0.25`); short smoke runs
    compare `traffic_gb_per_useful_gb` across fixed identical window durations.
- **Edge cases and diagnostics:**
  - *Zero useful bytes:* Harness rejects Hosting Cost scenarios with
    `U_corpus == 0`.
  - *Time-weighted integral:* Averaging storage continuously over
    `[t_warm, t_end]` prevents gaming via last-second deletion.
  - *Edition retirement and garbage collection:* Stage 2+ Full ADR scenarios
    include retiring obsolete editions (such as dropping `R1` after eager
    revocation per
    [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md));
    unreclaimed orphaned objects remain counted in durable bytes after retired
    editions leave `U_corpus`, exposing garbage collection lag directly in
    `storage_gb_per_useful_gb`.
  - *Control-plane share and state scaling:* Log `control_traffic_fraction`
    (non-object-payload protocol bytes such as gossip, discovery, health
    probes, and repair coordination divided by total wire bytes) and per-host
    protocol state (`state_bytes_per_host` and `index_entries_per_host` across
    small versus large Full/Holdout host counts) diagnostically to catch `O(N)`
    routing or object-index blowups before they overwhelm ordinary machines at
    50 TB scale.
  - *Asymmetric capacities:* Hosting Cost aggregates community-wide totals;
    per-branch imbalance is measured separately under Fairness.

### 4. Edit cost

Measures how localized and inexpensive it is to publish and replicate a
single-page correction in a living collection.

- **Workload.** Starting from a converged edition `R1`, an honest writer
  commits and publishes a standardized single-page correction `R2` — testing
  both an in-place change (such as `"1890"` to `"1891"` in
  [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions))
  and a byte-shifting insertion near the start of a multi-block file so file
  and directory chunking trade-offs are visible.
- **Formulas:**
  - `shards_changed_per_edit`: count of shard identifiers in `R2` absent from
    `R1` (`|Shards(R2) \ Shards(R1)|`), summarized as `p50` and `p95` across
    scheduled edits.
  - `bytes_sent_per_edit`: total wire bytes transmitted (`tx`) across
    `PeerTransport` by honest hosts from local commit `t_edit` until every new
    object or shard of `R2` reaches `k_target` (`>= 2`) flushed copies on
    distinct honest hosts (`t_propagated`), measured during dedicated
    quiet-background edit windows (normal control chatter active, no unrelated
    concurrent reader traffic).
  - `edit_propagation_time_s = t_propagated - t_edit` (virtual seconds,
    summarized as `p50` and `p95` across scheduled edits): captures how long a
    volunteer must stay online after saving a correction before other branches
    hold `k_target` durable copies (`null` if unconverged within `W_edit_max`,
    failing the floor).
- **Edge cases and staged expansions:**
  - *Pre-sharding Stage 2:* Before sharding ADRs land, count changed Merkle
    objects (`|Objects(R2) \ Objects(R1)|`) labeled
    `unit: "objects_pre_sharding"`; introducing sharding triggers a mandatory
    re-baseline when switching to shards.
  - *Unconverged edit:* Failing to reach `k_target` within `W_edit_max` sets
    `edit_converged = false` and fails the edit-cost floor.
  - *No-op edit:* Every benchmark edit must alter at least one byte so
    `R2 != R1`.
  - *Staged freshness and revocation workloads:* Once mutable collection heads
    land, add **update visibility latency** (`head_discovery_time_s`: elapsed
    time from `t_edit` until online subscribed branches discover `R2` or `E2`)
    so protocols cannot starve gossip to win `traffic_gb_per_useful_gb/day`.
    Once [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
    access envelopes land (Stage 3+), add a standardized member-revocation
    workload (`E1 -> E2`, such as revoking 1 reader from a 1,000-reader private
    collection) tracking envelope bytes written/sent and added read-open round
    trips.

### 5. Fairness

Measures whether libraries share serving load proportionally rather than
free-riding or saturating one branch — explicitly handling **asymmetric branch
sizes** (for example, 50 GB rural branches on 15 Mbps uplinks alongside 5 TB
university libraries on 1 Gbps fiber). Raw byte equality is *not* fair across
100:1 capacity ratios (and targeting `served / consumed == 1.0` across
asymmetric branches actively conflicts with having fiber universities carry
more egress than small branches), so Fairness tracks two capacity-consistent
views:

- **Capacity-normalized serving distribution:** For each active inbound-capable
  contributing honest host `h` (`budget_h > 0`, `online_seconds_h > 0`, and
  `uplink_bytes_per_sec_h > 0`), define its capacity weight
  `cap_weight_h = uplink_bytes_per_sec_h * online_seconds_h` and its
  capacity-adjusted serving share
  `s_h = (egress_h / sum(egress)) / (cap_weight_h / sum(cap_weight))` (where
  sums run over that contributor set; proportional sharing scores `1.0x` for
  every host regardless of branch size asymmetry). Report:
  - `capacity_share_p10` (bottom decile of `s_h`; higher toward `1.0x` catches
    free-riders or under-contributing hosts),
  - `capacity_share_p50` (median, diagnostic),
  - `capacity_share_p90` (top decile of `s_h`; lower toward `1.0x` catches
    systematically overburdened hosts), and
  - `busiest_capacity_adjusted_share` (`max_h(s_h)`; lower toward `1.0x`
    catches single-host hotspots — e.g., a host carrying `8.0x` its fair
    capacity share).
- **Sustained and burst uplink utilization on the busiest host:**
  - `busiest_uplink_utilization`: maximum fraction of online uplink capacity
    used by any honest host over the full measurement window `[t_warm, t_end]`:
    `max_h(egress_h / (uplink_bytes_per_sec_h * online_seconds_h))` (in `%`).
  - `peak_window_uplink_utilization`: maximum uplink fraction used by any
    honest host over any fixed `60 s` window within `[t_warm, t_end]` during
    which that host is online for at least `30 s`:
    `max_{h,w}(egress_{h,w} / (uplink_bytes_per_sec_h * online_seconds_{h,w}))`
    (in `%`). This catches short-term flash-crowd or repair bursts that
    saturate a home uplink while disappearing into a multi-day average.
- **Hard storage invariants (100% of seeds):**
  - `busiest_storage_utilization = max_h(durable_bytes_h / budget_h) <= 100%`
    on every honest host
    ([ADR 0001](./0001-decentralized-local-first-storage.md)).
  - `pinned_eviction_count == 0`: no honest host ever evicts user-pinned local
    retained data under storage pressure or community churn
    ([ADR 0001](./0001-decentralized-local-first-storage.md)).
- **Edge cases and diagnostics:**
  - *Per-class serve/consume and storage balance diagnostics:* Log raw
    `serve_consume_p10` / `p90` (`wire_bytes_served_h / wire_bytes_consumed_h`)
    strictly within homogeneous capacity classes (excluding
    `consumed_h == 0` publishers), and log `storage_utilization_p10` / `p90` to
    expose uneven disk packing that leaves busy branches without local edit
    headroom.
  - *Read-only patrons (`budget_h == 0`):* Reported in a separate diagnostic
    bucket rather than distorting contributor `capacity_share_p10`.
  - *Sleeping hosts (`online_seconds_h == 0`) or zero community traffic
    (`sum(egress) == 0`):* Offline hosts are excluded from utilization; if no
    peer meets the filter or `sum(egress) == 0`, mark affected metrics `null`
    (`UNMEASURABLE`).
  - *NAT-restricted direct-only hosts:* Direct scenarios scope
    `capacity_share_p10` / `p90` to inbound-capable contributors and report
    outbound-only NAT hosts in a separate diagnostic bucket, while Tor
    scenarios include all active contributors to verify onion services restore
    serving behind NAT.

### 6. Attack survival

Measures how far Dimensions 1–5 degrade when a configured share of peers are
actively hostile (for example, 20% hostile hosts spanning ADR 0005's adversary
types: droppers, tarpits, flooders, Byzantine corrupt-byte or false-claim
peers, and Sybil clusters; concrete threat assumptions are deferred to a
separate ADR).

- **Paired benign-versus-attack runs.** Every attack scenario pairs with a
  matched clean scenario using identical honest hosts, dataset, workload, link
  profile, and seed `s`, differing only by the added hostile peers.
- **Formulas (degradation vector over honest hosts only):**
  - Report both absolute scores under attack and paired degradation versus the
    matched clean run on the same seed:
    - Positive latency and cost metrics (`ttfp_p95_ms`,
      `read_bandwidth_amplification`, `recovery_time_s`, `time_below_k2_s`,
      `storage_gb_per_useful_gb`, `traffic_gb_per_useful_gb`,
      `bytes_sent_per_edit`, `edit_propagation_time_s`): **multiplier**
      `M_attack(s) / M_clean(s)` (e.g., `1.25x`; `1.00x` means zero
      degradation).
    - Bounded rate and utilization metrics (`read_success_rate`,
      `data_loss_fraction`, `busiest_uplink_utilization`,
      `peak_window_uplink_utilization`): **percentage-point shift**
      `M_attack(s) - M_clean(s)` (e.g., `-1.5 pp` read success, `+0.0 pp` data
      loss), avoiding division by zero when clean loss is `0%`.
  - **Collateral-damage protection for lossy/minority cohorts:** Partition
    honest hosts by scenario-declared network cohort (for example, `fiber`,
    `broadband`, `mobile_lossy`, `nat_outbound`, `tor_only`) and report:
    - `worst_cohort_read_success_delta`: minimum across cohorts of
      `read_success_rate_attack(c) - read_success_rate_clean(c)` (in `pp`),
      preventing abuse defenses from silently sacrificing the 5–10% honest
      peers on lossy mobile links while aggregate metrics still pass; and
    - `honest_peer_isolation_rate`: fraction of online honest hosts banned,
      blocklisted, or left with zero connected honest peers for longer than the
      scenario's isolation threshold `W_iso` during `[t_warm, t_end]` (`%`,
      lower is better).
  - Evaluating the entire vector prevents a black-hole attack that lowers
    traffic (`0.6x`) by killing reads from looking like an efficiency gain —
    `read_success_rate` immediately fails its floor.
  - **Hard integrity and confidentiality invariants (100% of seeds):**
    - `corrupt_accepted_count == 0` (zero tampered or malformed objects ever
      stored or returned).
    - Once [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) and
      [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
      activate: `unauthorized_decrypt_count == 0` (revoked or unprivileged
      readers never decrypt post-revocation edits or unshared subtrees) and
      `downgrade_accepted_count == 0` (readers reject any `ObjectRef::Keyed`
      pointing to `encryption = none`).
- **Edge cases:**
  - *Zero clean baseline or unrecovered attack:* If `M_clean(s) == 0` for a
    ratio metric, report `M_attack(s) - M_clean(s)`. If attack drives
    `ttfp_p95_ms` or `recovery_time_s` to `null`, mark `degradation = "FAILED"`
    and fail the attack-survival floor.
  - *Sybil exclusion:* Hostile identities never enter honest denominators.

### 7. Privacy

Measures what share of honest reads a colluding passive observer controlling a
fraction of hosts (for example, `f_obs = 10%`) can trace back to a reader.

- **Observer boundary and reference estimator.** Colluding observer hosts log
  **only** events visible at their own `PeerTransport` and gossip boundaries
  (`PeerContext`, requested CIDs/shards, virtual timestamps, connection/circuit
  reuse, and public announcements) — never simulator ground truth. After the
  run, a versioned deterministic **reference passive-observer estimator** runs
  strictly on that transcript and outputs `(read_event, predicted_reader)`
  attributions when evidence either (a) links a persistent reader identity or
  reused circuit directly to the request, or (b) clears a calibrated
  timing/gossip correlation threshold whose false-attribution rate is capped at
  `<= 5%`. The post-run scorer then compares attributions against ground truth
  and records both recall and `observer_precision` (preventing noisy guessing
  from inflating recall).
- **Formulas:**
  - `remote_read_traceability_rate = traced_remote_reads / honest_remote_reads`
    (primary simulated metric, `%`; lower is better), where
    `honest_remote_reads` counts honest reads issuing at least one outbound
    `PeerTransport` request.
  - `all_read_traceability_rate = traced_remote_reads / total_honest_reads`
    (companion metric capturing the genuine privacy benefit of ADR 0001
    offline local-first hits, which emit zero network traffic).
  - `median_anonymity_set`: median size of the observer's indistinguishable
    candidate-reader set across observed remote reads (`1` = uniquely traced).
- **Edge cases and limits:**
  - *Zero remote reads:* `remote_read_traceability_rate` is `null` (invalid
    network privacy scenario).
  - *Direct versus Tor baselines:* Direct fetches to a colluding host expose
    the caller's endpoint or persistent `PeerId`, giving a high direct baseline
    that quantifies how much Tor circuits and privacy defenses actually gain.
  - *Scope boundary and staged privacy checks:* Stage 3's primary simulated
    metric evaluates **reader network traceability** only. Publisher/editor
    traceability (identifying who authored `R2` or `E2`), holder/pinning
    linkability (mapping which branch retains a sensitive collection via public
    announcements), and host-visible metadata leakage (such as access-envelope
    slot counts or object/shard size patterns under
    [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
    are governed by the separate threat-model ADR and independent security
    reviews, and may graduate into additional observer-estimator metrics once
    those threat assumptions are ratified.
  - *Empirical check, not formal proof:* Observer scores test modeled leakage
    only; formal threat models and anonymity claims require the separate
    threat-model ADR and independent security review.

### 8. Ease of use

Measures how quickly and smoothly a newcomer goes from a clean machine to
opening and verifying their first page of a shared library collection.

- **Objective step rubric (`install_to_first_page_steps`).** Each distinct user
  action counts as `1` step so complexity cannot be buried in undocumented
  prerequisites:
  1. Installing Collective (one package command or installer launch);
  2. Running a distinct CLI command or subcommand;
  3. Editing a config file or manually copying/entering an out-of-band value
     (each separate opaque string a person must transfer — such as a peer
     address, node ID, and root citation if not bundled into one shareable
     link — counts as its own step);
  4. Initializing an identity, setting a storage budget, or mounting a
     collection if not automatic;
  5. Opening the collection and viewing the verified target page.
- **Two complementary tracks (never conflated):**
  - *Automated walkthrough check (CI):* Executes the documented walkthrough
    (exact commands deferred to the user walkthrough ADR) in a clean container
    or VM, mechanically verifying step count from the walkthrough manifest and
    catching broken onboarding flows. Scripted runtime is CI hygiene only —
    never substituted for human time.
  - *Human usability trials (milestone-gated):* Timed trials with first-time
    users unfamiliar with Collective following only published docs on a clean
    machine, recording `human_ttfp_p50_s` (nearest-rank median with failed
    trials right-censored above the trial cap `T_cap`, e.g., 15 minutes —
    never dropped), `human_completion_rate`, and qualitative friction notes.
  - *Day-2 core workflows (Stage 4 expansion):* Alongside Day-1 onboarding,
    add companion walkthrough checks and milestone human-trial tasks once CLI
    and mount commands exist covering (a) publishing a single-page correction,
    (b) pinning a local sub-collection within a storage budget, and
    (c) delegating or revoking read access
    ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

## Staged rollout, baselines, targets, and floors

Collective turns the scorecard on in four stages so PR scoring starts
immediately while inactive dimensions stay explicitly tagged
`status: "not_yet_active"` in a stable schema:

| Stage | Network & workload milestone | Dimensions activated | Reporting cadence |
| --- | --- | --- | --- |
| **Stage 1: First score** | Small in-memory cluster (full peer list, single-object fetches, placeholder storage, no abuse defense); publish and read a page | **1. Opening speed** (`direct` + `tor`, including `read_bandwidth_amplification`) | Every PR from Stage 1 onward |
| **Stage 2: Edits & departures** | Add single-page corrections, permanent departures (e.g., 30% including original publisher), temporary sleeping-laptop outages, and edition retirement | **2. Durability**, **3. Hosting cost**, **4. Edit cost** | PR Smoke + Full ADR + Holdout |
| **Stage 3: Fairness, attacks & privacy** | Add asymmetric branch sizes/demand, mobile/NAT cohorts, hostile peers (e.g., 20%), passive observers (e.g., 10%), and access/revocation workloads aligned with [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) and threat-model ADR | **5. Fairness**, **6. Attack survival**, **7. Privacy** | PR Smoke + Full ADR + Holdout (+ security review) |
| **Stage 4: Walkthrough & calibration** | Add Day-1/Day-2 user walkthroughs, human usability trials, bulk/filesystem workloads, and standalone real-machine TCP/disk/Tor calibration runs | **8. Ease of use** + real-machine companions | CI walkthrough + milestone trials & calibration |

### Baseline-first threshold governance

1. **Record the initial baseline first.** When a stage activates, run the
   simplest working implementation on the locked scenarios and commit its
   baseline JSON. Expect poor initial scores. Do **not** invent targets or
   floors or tune protocols before committing the baseline.
2. **Ratify targets and floors before tuning.** Commit two thresholds per
   `(scenario, profile, metric)` in `scorecard/thresholds.json`:
   - **Target:** when user experience is good enough and engineering effort
     should move to dimensions still short of target.
   - **Floor:** the minimum acceptable bar no change may breach. Initial floors
     anchor at the baseline (with a narrow tolerance margin for neutral
     refactors) and **ratchet upward** whenever an accepted ADR delivers a
     lasting gain so improvements cannot erode silently.
   - Hard invariants (`corrupt_accepted_count == 0`,
     `busiest_storage_utilization <= 100%`, `pinned_eviction_count == 0`,
     identical trace fingerprints, plus `unauthorized_decrypt_count == 0` and
     `downgrade_accepted_count == 0` once encryption activates) apply
     immediately with zero tolerance.
3. **When a scenario or simulator change requires a new baseline.** Every
   baseline binds to a provenance tuple: `(simulator_version,
   scenario_manifest_sha256, link_profile_sha256, seed_set_id)`. Record a new
   baseline whenever any of the following changes:
   - Scenario topology, host count, dataset fixture, workload schedule, churn
     rate, or adversary share changes;
   - Link, NAT, or Tor parameters are recalibrated from real machines
     ([ADR 0005](./0005-deterministic-simulated-network.md));
   - Simulator PRNG derivation, tie-breaking, or bandwidth-queue math changes;
   - A metric formula or unit changes (such as switching Edit Cost from
     pre-sharding objects to shards); or
   - A new rollout stage activates.

   **Strict separation rule:** Never mix a scenario, profile, or simulator
   re-baseline with a protocol or storage change in the same PR. Merge the
   re-baseline PR alone first (recording old-versus-new baseline numbers for
   transparency), then evaluate the protocol PR cleanly against it.

## Scenario tiers, dual profiles, paired seeds, and holdouts

### Three scenario tiers

| Tier | When run | Wall-clock budget | Scale & scope | Paired seeds | Seed range | Purpose |
| --- | --- | --- | --- | --- | --- | --- |
| **PR Smoke** (`scenarios/smoke/`) | Every PR (CI + local pre-push) | `<= 2 min` (target 30–90 s) | 20–100 hosts, virtual minutes to hours; all active dimensions + duplicate-seed trace check | `n = 5` | `1,000–1,099` | Fast floor-breach and regression guard |
| **Full ADR** (`scenarios/full/`) | Before accepting any protocol/storage ADR; releases & scheduled CI | `10–30 min` | Hundreds to thousands of hosts, virtual days/weeks; churn, flash crowds, NAT/Tor, adversaries | `n = 20` (`30+` for small gains) | `10,000–10,999` | Authoritative trade-off evaluation, target check, floor ratcheting |
| **Holdout** (`scenarios/holdout/`) | Pre-acceptance ADR & milestone gate only (never everyday tuning) | `10–25 min` | Unseen topologies, popularity skews, staggered departures, higher jitter, varied adversary mixes | `n = 10` min (`20` default for high-variance churn/attack) | `90,000–99,999` + CI-drawn unseen seeds | Detect overfitting by humans or coding agents |

### Dual direct and Tor-like coverage

Every network-exercising scenario across all three tiers runs under **both**
link profiles from [ADR 0005](./0005-deterministic-simulated-network.md):

- **`direct` profile:** asymmetric home broadband (e.g., 100 Mbps down / 15
  Mbps up), institutional fiber, mobile/cellular (higher jitter and drops), and
  NAT-restricted outbound-only hosts.
- **`tor` profile:** simulated Tor circuits with 6-hop setup delay amortized by
  circuit reuse, higher per-RTT latency, lower per-circuit throughput, and
  inbound reachability across NAT via onion services.

Full ADR and Holdout suites also include **mixed `dual` scenarios** combining
public direct libraries, NAT-restricted home branches, and Tor-only privacy
readers ([ADR 0006](./0006-transport-independent-service-interfaces.md)).
Baselines, targets, and floors stay **separate per profile** and are never
averaged across `direct` and `tor`.

### Paired seed policy and separating signal from noise

1. **Exact seed pairing.** Compare `base` and `candidate` on the exact same
   scenario, profile, and integer seed list. Because
   [ADR 0005](./0005-deterministic-simulated-network.md) isolates per-host
   ChaCha20 streams by `(master_seed, host_id, subsystem_tag)`, protocol
   changes inside host code do not scramble scenario-driver events (reader
   arrivals, departures, link jitter), making paired differences
   `delta(s) = M_after(s) - M_before(s)` low-variance.
2. **Why `n = 5` for PR smoke and `n = 20` for Full ADR.** Five seeds fit the
   2-minute PR budget while filtering single-seed outliers via the median. For
   authoritative ADR decisions, `n = 20` paired seeds give distribution-free
   power without normality assumptions: under an exact two-sided paired sign
   test, 15 of 20 seeds improving gives `p = 0.041 < 0.05` (16 of 20 gives
   `p = 0.012`), and 20 paired deltas support both a Wilcoxon signed-rank test
   (`alpha = 0.05`) and a deterministic **95% bootstrap confidence interval**
   (10,000 resamples using a pinned analysis seed so CIs repeat bit-for-bit).
3. **Claiming a real gain.** An ADR may claim improvement on a target metric
   only when (a) the 95% paired bootstrap CI excludes zero on the improving
   side (consistent with Wilcoxon `p < 0.05`), and (b) the median paired change
   clears the metric's **minimum practical effect threshold** (e.g., `>= 2%`
   relative shift or `>= 5 ms` on latency).
4. **Across-seed floor enforcement.** Every metric reports its across-seed
   **median**, **interquartile range (`p25`–`p75`)**, and **worst seed**:
   - Hard invariants (`corrupt_accepted_count == 0`, storage budget limits,
     `pinned_eviction_count == 0`, and active confidentiality/downgrade
     invariants) must pass on **100% of seeds**.
   - Reliability floors (`data_loss_fraction`, `read_success_rate`) enforce
     both the across-seed median and a **worst-seed bound** so losing 15% of
     data on 1 of 20 seeds cannot hide behind a `0%` median.
   - Latency, cost, fairness, and privacy floors enforce the across-seed median
     and warn when more than 10% of individual seeds breach the floor.

### Holdout governance against overfitting

Humans and coding agents naturally overfit scenarios they iterate on — tuning
timeouts to one RTT or fan-out to one cluster size. Collective counters this
with a two-layer holdout policy:

1. **Separated, protected holdout suite (`scenarios/holdout/`).** Per
   [ADR 0007](./0007-workspace-layout-and-dependency-rules.md), holdout
   scenarios live separately under `scenarios/holdout/`, excluded from everyday
   development commands and protected by `CODEOWNERS` / human review so feature
   PRs and tuning loops cannot modify or iterate on them. They vary cluster
   scale, popularity skew, staggered multi-wave departures, harsher mobile
   loss, edit offsets, and adversary mixes on disjoint seeds (`90,000–99,999`).
2. **CI-injected unseen seeds and holdout rotation.** The ADR-acceptance CI
   gate runs both the fixed holdout seeds and a freshly drawn unseen seed batch
   (recorded in the ADR artifact afterward for full open reproducibility).
   Whenever a holdout scenario catches a real defect and graduates into
   `scenarios/full/`, maintainers replace it with a freshly parameterized
   holdout scenario so the suite never goes stale.

**Holdout gate verdict:** Accepting an ADR requires clearing all active floors
on the holdout suite **and** keeping directional agreement with Full ADR gains.
A change that wins on Full ADR yet breaches a holdout floor or loses its gain
under unseen conditions is **rejected as overfit**.

## Result storage, automated comparison, and non-simulated measures

### Canonical JSON format and repository layout

All scorecard definitions, baselines, and snapshots use UTF-8 **canonical
JSON** (sorted keys, exact integer raw counters alongside derived display
values) for clean Git diffs and zero external database dependencies:

```json
{
  "schema_version": 1,
  "provenance": {
    "git_commit": "a1b2c3d4",
    "simulator_version": "0.1.0",
    "suite": "full_adr",
    "scenario_manifest_sha256": "9f86d0...",
    "link_profile_sha256": "4b2277...",
    "seed_set_id": "full-adr-v1",
    "seeds": [10000, 10001, 10002]
  },
  "scenarios": {
    "library-500-churn": {
      "tor": {
        "trace_fingerprints": { "10000": "e3b0c4..." },
        "dimensions": {
          "opening_speed": {
            "status": "active",
            "metrics": {
              "ttfp_p95_ms": {
                "median": 1420,
                "p25": 1350,
                "p75": 1510,
                "worst": 1690,
                "censored": false,
                "per_seed_ns": [1380000000, 1420000000, 1490000000]
              },
              "read_success_rate": {
                "median": 0.996,
                "worst": 0.991,
                "per_seed_counts": [[996, 1000], [997, 1000], [991, 1000]]
              }
            }
          },
          "ease_of_use": { "status": "not_yet_active" }
        }
      }
    }
  },
  "non_simulated_refs": []
}
```

Repository storage pairs [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)'s
`scenarios/` layout and `collective-sim-cli` runner with small committed
scorecard governance files while keeping raw PR outputs out of Git:

- **Committed in Git:**
  - `scenarios/{profiles,smoke,full,holdout}/`: calibrated profiles and
    versioned scenario manifests
    ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)).
  - `scorecard/thresholds.json`: active rollout stage, per-`(scenario, profile,
    metric)` targets, floors, worst-seed bounds, and minimum practical effect
    thresholds.
  - `scorecard/baselines/{smoke,full,holdout}.json`: authoritative baselines,
    updated only on standalone re-baseline PRs or accepted ADRs that ratchet
    baselines and floors.
  - `scorecard/records/adr-NNNN-*.json`: permanent before/after comparison
    snapshots and non-simulated milestone reports cited by accepted ADRs.
- **Ephemeral CI artifacts (never committed on everyday PRs):**
  - Per-PR raw JSON runs and trace logs upload strictly as CI artifacts,
    avoiding repository bloat and merge conflicts.

### Automated comparison and PR / ADR reporting

`collective-sim-cli compare baseline.json candidate.json thresholds.json`
automates comparison locally and in CI:

1. **Provenance compatibility check:** Verifies matching `simulator_version`,
   `scenario_manifest_sha256`, `link_profile_sha256`, and `seeds[]` — refusing
   incompatible comparisons unless explicitly invoked in re-baseline audit
   mode.
2. **Paired statistics and exit codes:** Computes paired per-seed deltas,
   medians, 95% deterministic bootstrap CIs, worst-seed bounds, and statuses
   (`TARGET_MET`, `PASS`, `FLOOR_FAIL`, `INVARIANT_FAIL`, `NOT_YET_ACTIVE`),
   exiting non-zero on any invariant failure, floor breach, or trace-hash
   mismatch.
3. **Standardized Markdown reports:**
   - **Every PR** receives an automated Markdown table covering active PR Smoke
     dimensions across `direct` and `tor` (`Baseline`, `Candidate`, `Paired
     delta [95% CI]`, `Floor`, `Target`, `Status`).
   - **Every protocol or storage ADR** includes an `Evaluation` section citing
     its snapshot in `scorecard/records/` with Full ADR paired tables (`direct`
     and `tor`, `n = 20`), Holdout gate verdict, explicit trade-off disclosures
     for non-floor regressions, and non-simulated companion records.

### Non-simulated measures alongside simulated scores

As noted in
[ADR 0005](./0005-deterministic-simulated-network.md#grounding-calibration-and-limits-of-simulated-time),
virtual time cannot measure CPU cycles, disk I/O, live OS/Tor congestion, human
confusion, or cryptographic soundness. Four companion records sit alongside
simulated scores in `scorecard/records/`:

| Gap in simulated time | Companion evaluation | Cadence & trigger | How it links back to the scorecard |
| --- | --- | --- | --- |
| **CPU, memory & state scale** (CID hashing, codecs, encryption, scheduling, 50 TB object indexes) | Real-machine micro/macro benchmarks on pinned reference hardware (CPU ms/MB, peak RSS, RAM per million objects, idle background wakeups) | PRs touching codecs/crypto/core loops/indexes + milestone gates | Tracked with hardware-scoped regression budgets next to Hosting Cost & Opening Speed |
| **Disk I/O & live TCP/Tor dynamics** (`fsync`, compaction/SSD write rate, TCP congestion, HTTP/1.1 framing, Arti bootstrap, live Tor relays) | Standalone multi-process parity & two-node direct/live-Tor calibration runs ([ADR 0005](./0005-deterministic-simulated-network.md), [ADR 0006](./0006-transport-independent-service-interfaces.md)) | Stage 4 onward + transport/storage engine changes | Divergence `> 25%` on median latency or throughput triggers profile recalibration and a standalone re-baseline |
| **Human usability** (jargon, unclear errors, onboarding & Day-2 workflow friction) | Timed trials with first-time human participants on clean machines (onboarding plus publish, pin, and access-control tasks) | Stage 4 milestone + major CLI/onboarding/mount changes | Supplies `human_ttfp_p50_s` and `human_completion_rate` for Dimension 8; never replaced by scripted CI time |
| **Formal privacy & security** (unmodeled side channels, active correlation, metadata leakage, crypto flaws) | Independent security & threat-model review | Before claiming Privacy targets or shipping crypto/identity/Tor changes | Mandatory co-sign beside simulated `remote_read_traceability_rate`; simulation alone cannot certify anonymity |

## Walkthrough: evaluating chunked shard transfers

To see how the scorecard decides a concrete protocol change without collapsing
dimensions into one number, consider a Stage 3 ADR switching shard replication
and multi-object fetches from **one-object-at-a-time requests**
(`PeerTransport::request`) to **chunked shard transfers**
(`PeerTransport::open_stream`, per
[ADR 0006](./0006-transport-independent-service-interfaces.md#supporting-single-lookups-and-bulk-streaming)).
*All numbers below are illustrative examples; no simulator or protocol
implementation exists yet.*

### Step 1: Locked baseline and active thresholds

The baseline for `library-500-mixed` (`n = 20` seeds `10,000–10,019`, both
`direct` and `tor`, plus matched 20% hostile-peer and 10% passive-observer
variants) is committed. Under one-object-at-a-time fetches, Tor opening speed
(`ttfp_p95_ms = 6,840 ms`, target `<= 2,500 ms`) and post-departure recovery
(`recovery_time_s = 14,200 s`, target `<= 3,600 s`) miss their targets because
every object pays a full Tor round trip.

### Step 2: Candidate A breaches floors and is rejected

**Candidate A** streams whole shards greedily with no per-peer stream cap and
buffers each shard completely before CID verification. On PR Smoke (`n = 5`),
it cuts Tor `ttfp_p95_ms` by 72% and `recovery_time_s` by 75% — an easy win
under a naive composite score.

The comparator **rejects Candidate A automatically** for three breaches:

- **Fairness floor breach:** Uncapped shard streams pin popular home branches
  at `busiest_uplink_utilization = 96%` (floor `<= 85%`) and
  `peak_window_uplink_utilization = 100%` (floor `<= 90%`).
- **Attack survival floor breach:** Under 20% hostile peers (tarpits and
  mid-stream corruption), full-shard buffering forces full restarts and pushes
  `ttfp_p95_ms` attack degradation to `3.40x` (floor `<= 2.00x`).
- **Storage budget invariant breach:** Buffering unverified multi-megabyte
  shards pushes small branches above `100%` storage budget.

### Step 3: Candidate B on paired Full ADR seeds (`n = 20`)

The author revises the protocol into **Candidate B** using ADR 0006's
pull-based backpressure, bounded per-peer stream caps, `idle_chunk_timeout`,
and incremental per-object CID verification with resume. Paired runs against
`base` on the **exact same 20 seeds** (`10,000–10,019`) yield (key `tor` and
`direct` highlights; Stage 4 Ease of use is `not_yet_active`):

| Dimension & metric | Profile | Baseline (median) | Candidate B (median) | Paired delta `[95% CI]` | Worst seed | Floor | Target | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Opening:** `ttfp_p50_ms` | `tor` | `2,910 ms` | `1,140 ms` | `-1,770 ms [-1,920, -1,610]` | `1,390 ms` | `<= 3,100 ms` | `<= 1,200 ms` | `TARGET_MET` |
| **Opening:** `ttfp_p95_ms` | `tor` | `6,840 ms` | `2,180 ms` | `-4,660 ms [-5,040, -4,290]` | `2,540 ms` | `<= 7,200 ms` | `<= 2,500 ms` | `TARGET_MET` |
| **Opening:** `ttfp_p95_ms` | `direct` | `410 ms` | `295 ms` | `-115 ms [-135, -95]` | `340 ms` | `<= 450 ms` | `<= 300 ms` | `TARGET_MET` |
| **Opening:** `read_success_rate` | `tor` | `98.8%` | `99.4%` | `+0.6 pp [+0.3, +0.9]` | `98.7%` | `>= 98.0%` (worst `>= 97.0%`) | `>= 99.5%` | `PASS` |
| **Opening:** `read_bandwidth_amplification` | `tor` | `1.34` | `1.22` | `-0.12 [-0.15, -0.09]` | `1.29` | `<= 1.60` | `<= 1.25` | `TARGET_MET` |
| **Durability:** `data_loss_fraction` | `tor` | `0.00%` | `0.00%` | `0.00 pp [0.00, 0.00]` | `0.00%` | `<= 0.00%` (worst `<= 0.00%`) | `0.00%` | `TARGET_MET` |
| **Durability:** `recovery_time_s` | `tor` | `14,200 s` | `3,120 s` | `-11,080 s [-11,900, -10,250]` | `3,890 s` | `<= 15,000 s` | `<= 3,600 s` | `TARGET_MET` |
| **Durability:** `time_below_k2_s` | `tor` | `4,860 s` | `940 s` | `-3,920 s [-4,310, -3,540]` | `1,280 s` | `<= 5,400 s` | `<= 1,200 s` | `TARGET_MET` |
| **Hosting:** `storage_gb_per_useful_gb` | `tor` | `3.28` | `3.28` | `0.00 [-0.01, +0.01]` | `3.31` | `<= 3.50` | `<= 3.30` | `TARGET_MET` |
| **Hosting:** `traffic_gb_per_useful_gb/day` | `tor` | `0.42` | `0.37` | `-0.05 [-0.07, -0.03]` | `0.41` | `<= 0.50` | `<= 0.35` | `PASS` |
| **Edit:** `shards_changed_per_edit` | `tor` | `1` | `1` | `0 [0, 0]` | `1` | `<= 2` | `<= 1` | `TARGET_MET` |
| **Edit:** `bytes_sent_per_edit` | `tor` | `48.2 KB` | `44.9 KB` | `-3.3 KB [-4.1, -2.5]` | `47.0 KB` | `<= 60.0 KB` | `<= 40.0 KB` | `PASS` |
| **Edit:** `edit_propagation_time_s` (`p95`) | `tor` | `14.6 s` | `6.1 s` | `-8.5 s [-9.4, -7.6]` | `7.8 s` | `<= 20.0 s` | `<= 10.0 s` | `TARGET_MET` |
| **Fairness:** `busiest_uplink_utilization` | `direct` | `62.0%` | `68.5%` | `+6.5 pp [+4.2, +8.8]` | `74.0%` | `<= 85.0%` | `<= 70.0%` | `PASS` (trade-off) |
| **Fairness:** `peak_window_uplink_utilization` | `direct` | `78.0%` | `83.5%` | `+5.5 pp [+3.1, +7.9]` | `87.2%` | `<= 90.0%` | `<= 85.0%` | `PASS` (trade-off) |
| **Fairness:** `capacity_share_p10` / `p90` | `direct` | `0.64x / 1.55x` | `0.66x / 1.62x` | `+0.02x / +0.07x` | `0.58x / 1.78x` | `>= 0.50x` / `<= 2.00x` | `>= 0.70x` / `<= 1.50x` | `PASS` |
| **Attack:** `ttfp_p95_ms` multiplier (20% hostile) | `tor` | `1.48x` | `1.39x` | `-0.09x [-0.15, -0.03]` | `1.56x` | `<= 2.00x` | `<= 1.50x` | `TARGET_MET` |
| **Attack:** `worst_cohort_read_success_delta` | `tor` | `-2.4 pp` | `-1.9 pp` | `+0.5 pp [+0.1, +0.9]` | `-2.8 pp` | `>= -4.0 pp` | `>= -2.0 pp` | `TARGET_MET` |
| **Attack:** `honest_peer_isolation_rate` | `tor` | `0.6%` | `0.4%` | `-0.2 pp [-0.4, +0.0]` | `0.9%` | `<= 2.0%` | `<= 0.5%` | `TARGET_MET` |
| **Attack:** `corrupt_accepted_count` | `tor` | `0` | `0` | `0` | `0` | `== 0` (100% seeds) | `0` | `TARGET_MET` |
| **Privacy:** `remote_read_traceability_rate` | `tor` | `11.2%` | `11.5%` | `+0.3 pp [-0.4, +1.0]` | `13.1%` | `<= 15.0%` | `<= 10.0%` | `PASS` (noise) |

Every rule fires cleanly without a composite number:

- **Signal verified:** Tor `ttfp_p95_ms` (`-4,660 ms`), `recovery_time_s`
  (`-11,080 s`), `time_below_k2_s` (`-3,920 s`), and `edit_propagation_time_s`
  (`-8.5 s`) have 95% CIs far from zero and reach their targets across both
  `tor` and `direct`.
- **Noise distinguished from regression:** Privacy's `+0.3 pp` shift has a 95%
  CI `[-0.4, +1.0]` spanning zero — classified as noise, not a privacy hit.
- **Explicit non-floor trade-off:** Direct `busiest_uplink_utilization` rises
  by `+6.5 pp` (`62.0% -> 68.5%`) and `peak_window_uplink_utilization` rises by
  `+5.5 pp` (`78.0% -> 83.5%`) during bursty shard streaming. Because both stay
  comfortably under their floors (`85.0%` and `90.0%`) while delivering a 3.1x
  Tor opening speedup and 4.5x faster durability recovery, the ADR discloses
  this trade-off explicitly and advances to the holdout gate.

### Step 4: Holdout gate and non-simulated checks

Before acceptance, CI runs `scenarios/holdout/` (`n = 10` disjoint seeds
`90,000–90,009` plus 5 freshly drawn CI seeds over unseen 1,200-host
topologies, heavier mobile loss, and staggered departures):

- **Holdout verdict — KEEP:** Tor `ttfp_p95_ms` improves by 64% (95% CI
  excludes zero), `recovery_time_s` drops by 74%, `data_loss_fraction` stays
  `0.00%` on every seed, `busiest_uplink_utilization` reaches `73.2%` (below
  `85.0%`), `peak_window_uplink_utilization` reaches `86.4%` (below `90.0%`),
  `worst_cohort_read_success_delta` stays above `-2.5 pp` on the harsher mobile
  cohort, and `corrupt_accepted_count` is `0`. Had Candidate B overfit
  `idle_chunk_timeout` to Full ADR's RTT, the high-jitter mobile holdout would
  have triggered spurious timeouts, breached `read_success_rate` and
  `worst_cohort_read_success_delta`, and **rejected** the change as overfit.
- **Non-simulated companion check:** The ADR attaches duplex-stream HTTP/1.1
  streaming conformance tests
  ([ADR 0006](./0006-transport-independent-service-interfaces.md)) and
  real-machine benchmarks confirming incremental per-object CID hashing keeps
  peak RSS flat and CPU cost within budget.
- **Acceptance and ratcheting:** On merge, the snapshot is committed under
  `scorecard/records/`, authoritative baselines update, and the Tor
  `ttfp_p95_ms` and `recovery_time_s` floors ratchet upward to protect the
  gains permanently.

## Alternatives considered

| Decision area | Chosen approach | Main alternative(s) | Why the chosen approach won |
| --- | --- | --- | --- |
| **Aggregation model** | Eight separate dimensions with per-metric floors, targets, and explicit trade-off disclosures | Single weighted composite score; or ad-hoc per-PR benchmarks without shared floors | Weighted composites mask catastrophic losses with arbitrary weights; ad-hoc benchmarks let one PR silently regress unmeasured dimensions |
| **Seed & tier policy** | Three tiers (`n = 5` smoke, `n = 20` Full ADR, `n = 10`–`20` Holdout) with paired seeds and non-parametric CIs | Single-seed deterministic spot checks; or live multi-machine clusters only | Single seeds cannot separate gain from noise; live clusters are too slow and noisy to gate every PR and ADR, though still required for calibration |
| **Profile coverage** | Run every network scenario under both `direct` and `tor` with separate thresholds | Direct-only tuning with late manual Tor checks; or averaging direct and Tor scores | Chatty protocols pass direct links and collapse on Tor; averaging conceals failures on whichever profile regressed |
| **Holdout design** | Protected in-repo `scenarios/holdout/` (`CODEOWNERS`, excluded from dev loop) + CI-drawn unseen seeds & rotation | No holdout suite; or 100% private external holdout repo | No holdout invites human and agent overfitting; a purely private repo harms open-source reproducibility after an ADR gate |
| **Result storage** | Versioned canonical JSON baselines/thresholds/ADR records in Git + ephemeral CI PR artifacts | External benchmark DB only; or committing raw logs on every PR | Git-versioned JSON binds baselines to commits with zero external infrastructure while preventing repo bloat from raw PR logs |

## Costs, compatibility, and when to revisit

**Costs we accept:**

- Building and maintaining scenario manifests, calibrated link profiles, the
  reference passive-observer estimator, canonical JSON schemas, and the paired
  comparator in `collective-sim-cli`.
- Ongoing CI time (up to 2 minutes per PR and 10–30 minutes for Full ADR and
  Holdout gates).
- Governance discipline: keeping re-baseline PRs separate from protocol PRs,
  ratcheting floors after accepted ADRs, and rotating holdout scenarios when
  one graduates into `scenarios/full/`.
- Running real-machine benchmarks, human usability trials, and independent
  security reviews outside the simulator so virtual time never creates blind
  spots.

**Compatibility impact.** The scorecard touches no stored edition bytes
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0004](./0004-implementation-language-and-stored-formats.md)), so changing
metrics, thresholds, or timing models never invalidates stored books or
citations. Changes to simulator timing, PRNG streams, link profiles, or
scenarios *do* break direct comparability with earlier baselines; the
provenance-hash check detects mismatches automatically and enforces clean
standalone re-baselines.

**Revisit this decision if:**

- `n = 20` paired seeds proves too noisy to distinguish realistic protocol
  improvements (or too slow for ADR iteration);
- PR Smoke routinely exceeds 2 minutes and slows everyday development;
- Real-machine calibration or human usability trials repeatedly reveal a
  user-visible regression missed by the eight current dimensions; or
- Automated coding agents bypass `CODEOWNERS` / workflow discipline by reading
  `scenarios/holdout/` during tuning, justifying moving holdout scenario
  definitions strictly into an isolated external CI gate.

Concrete threat-model and privacy assumptions, concrete user walkthrough
commands, and the protocol, storage, sharding, routing, placement, replication,
fairness, and abuse-defense algorithms evaluated by this scorecard are separate
decisions.
