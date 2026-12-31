# Opening a cited page after the publisher leaves

Run the [ADR 0020 B2/B3 experiment](../../../../docs/adrs/0020-joining-bootstrap-and-network-membership.md#bootstrap-simulation)
from the repository root:

```sh
cargo run --locked -q -p collective-sim-cli -- bootstrap-experiment \
  --output "$TMPDIR/bootstrap.json"
```

Omit `--output` for the table alone. `--seeds` selects a subset of
`1000..=1004` (default: all five). Each arm runs twice in fresh simulators.
Replay drift or an audit failure stops the command. Expected unavailable
reads are observations, not execution errors. This everyday command
never runs Holdout. No experiment changes the loopback preview.

## What changes between arms

`hints_only` uses supplied and saved contacts. `bounded_exchange` can
also ask a verified neighbor for up to three introductions, to a depth
of three. Both use the [same search](../../../collective-host/docs/external/host.md#find-a-first-peer),
seed, starting stores, link settings and event times. An **anchor** can
introduce volunteers without serving objects or learning the target.

On a local miss, seek up to three neighbors. Open a fresh session with
each, in order. Ask each willing peer once about the first missing
content identifier (CID) with `HasObject`. Try positive replies in that
order for the remaining path. There is no provider directory or further
routing. Verify raw bytes against each CID, then decode and check the
required links before following the requested title and page number.

## Reading the cases

The [driver](../../src/bootstrap/mod.rs) publishes a draft collection
with `Town history` pages 7 and 8 and a separate `Atlas` page 7. The
publisher leaves before the cold request at one virtual second.

| Case | What to look for |
| --- | --- |
| `surviving_anchor` | Both reach a non-holder. Only exchange learns the branch's address and verifies page 7. |
| `replacement` | Both original contacts are gone. At 91 seconds an independent contact restores the same citation. At 181 and 271 seconds, try page 8 with saved contacts alone, first while the branch sleeps and then after it wakes. At 361 seconds page 7 is retained: no search, refresh or upload. |
| `no_hints`, `outbound_only` | No introductions, or an old address for a branch now behind a router that blocks inbound calls. The reader is also outbound-only. No relay is modeled. |
| `biased_cycle` | The anchor suggests the departed publisher and a peer that points back. The first call to that peer loses its reply. A surviving copy outside the cycle is not discoverable. |
| `no_holder`, `missing_page`, `not_listed` | An empty store, a listed page 7 with unavailable bytes, and page 9 absent from a verified book are different outcomes. |
| `corrupt_root`, `corrupt_page`, `invalid_links` | Reject altered bytes at the indicated hop. A root with the correct hash but missing required links also fails to establish a join. |
| `denied` | In the private pool, the simulated channel has no admission proof. No contacts, CID probes or objects follow. |

## Which readers finish?

Read `profiles.<name>.cold_start` separately for each network. Count
**one cold visit per case per seed**. Every reader gets the full time
allowance. Include failed introductions, missing data, bad bytes and
the private denial test: 11 attempts on direct and simulated Tor, 12
on mixed `dual`. The other four `replacement` visits share state and
are diagnostics, not new cold starts.

- Divide each of `eligible_peers_reached`, `verified_roots` and
  `verified_pages` by **all** eligible attempts. Reaching several
  neighbors counts once. Check `failures` and `verified_pages_by_case`
  before interpreting a gain.
- `p50_ns` and `p95_ns` rank only complete verified pages, starting
  before contact search. Below 50% or 95% completion respectively,
  the percentile is **censored**: slow failures could be hiding.
  No completions means `null`, never zero time.
- `peers_tried` sums distinct destinations **per visit**, including
  failed dials. `dials` counts every session attempt, including retries
  and rechecks. Count bytes and messages on failures too. `sources`
  groups accepted contacts by original introduction source, not by
  peer or dial. With no acceptances, `distinct_sources` is zero and
  `largest_source_share` is `null`. Sources do not prove independence.

These are pooled counts and times for the fixed cases, not estimates
of population prevalence. `across_seeds` gives the raw counts and times
in `seeds` order with medians, quartiles, worst values and censoring.
`paired_verified_page_rate` compares **one rate per seed**. Neither
individual visits nor duplicate runs are independent pairs.

## Raw report

In `bootstrap_experiment` JSON (schema 1), pair by profile, case, seed
and visit. `direct` and `tor` use the respective `broadband` profiles.
`dual` tests a private reader on the mixed profile's Tor-only cohort
alongside live direct and other private endpoints, **not** transport
fallback. All pools use the same public-format fixture. Admission and
session proofs are doubles, not production authentication or a test of
content secrecy.

- `conditions` gives fixed budgets. `supplied` groups local hints by
  source: original link (1), independent introduction (2), and ineligible
  routes or pools (3). `search.sources` attributes accepted contacts and
  attempts to the original source, including descendants. Search charges
  reserve a full attempt even on failed dials; these are not wire bytes.
- `eligible_neighbor_ns`, `verified_root_ns` and `verified_page_ns` are
  separate offsets from `start_ns`. `null` means not reached; zero can
  mean local verification. `verified_path` lists only checked objects.
  `page_sha256` covers the requested plaintext, including its newline.
- `events` includes zero-byte dials and retries. `route` is the attempted
  endpoint kind; `selected_path` is `sim` (direct), `tor`, or `null` before
  dispatch. `wire_bytes` counts requests and replies once at the sender.
  `control_bytes` and `control_messages` count nonempty frames for session
  checks, introductions and presence probes, excluding both directions
  of `GetObject`. Times are virtual, not wall-clock measurements.

## Freeze and check the candidate

**Predeclared test:** require at least **+5 percentage points** in the
median paired change in verified-page completion (exchange minus hints).
One more completion per twenty attempts is the minimum return for extra
traffic and disclosure to introducers. Require the
[paired 95% interval and signed-rank test](../internal/scoring.md#compare-paired-seeds)
to agree on an improvement on **each** profile in **each** batch. Faster
successes, more connections or a strong result elsewhere cannot qualify.

From a clean, committed checkout, use new output paths. Full measures
all 20 pairs (`10000..=10019`) without opening protected workloads:

```sh
cargo build --release --locked -p collective-sim-cli
target/release/collective-sim-cli bootstrap-experiment full \
  --output "$TMPDIR/bootstrap-full.json" --raw-dir "$TMPDIR"
```

Only at a [protected acceptance gate](../../../../scenarios/holdout/README.md),
draw 20 fresh, unique seeds outside the tuning and locked Holdout
ranges. Set `new_seeds` to that comma-separated list. Run once, without
retuning:

```sh
target/release/collective-sim-cli bootstrap-experiment holdout \
  --frozen-full "$TMPDIR/bootstrap-full.json" --extra-seeds "$new_seeds" \
  --jobs 8 --output "$TMPDIR/bootstrap-holdout.json" --raw-dir "$TMPDIR"
```

- The gate reproduces the frozen record byte for byte, including the
  SHA-256 of all observations. It checks the ordinary Smoke, Full and
  Holdout suites against their own locked baselines and active floors.
  Those workloads do **not** run the bootstrap policy.
- B2 checks `90000..=90019` and the fresh batch separately. The cases
  stay fixed; new seeds vary simulated timing and search choices,
  not the population of libraries. `accept` applies to this experiment
  only. `reject` or `inconclusive` retains hints alone. Replay, safety,
  provenance and floor failures stop the command with a nonzero exit.
- `--output` saves a compact record for these two commands. Optional
  `--raw-dir` saves temporary `bootstrap-<seed_set_id>.json` reports.
  Neither overwrites existing files. Check the verdict even on exit 0.
  Use the recorded input commit and seed lists to reproduce a gate;
  never commit the raw reports or tune against Holdout.
