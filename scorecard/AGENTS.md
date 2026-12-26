# Working in `scorecard/`

Follow the [repository guidance](../AGENTS.md) and
[`scorecard/README.md`](./README.md). This directory holds versioned evaluation
artifacts for Collective's eight-dimension user-visible scorecard
([ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Baseline and artifact hygiene

- **Never** edit [`baselines/`](./baselines/README.md) or loosen
  [`thresholds.json`](./thresholds.json) in everyday feature or protocol PRs.
  Baselines change only in standalone re-baseline PRs (when scenarios, link
  profiles, or simulator fidelity change — see
  [`scenarios/AGENTS.md`](../scenarios/AGENTS.md)) or in accepted ADRs that
  ratchet baselines and floors.
- **Never** commit ephemeral per-PR scorecard candidate outputs. Commit only
  versioned thresholds, authoritative canonical sorted-key JSON baselines
  ([`smoke.json`](./baselines/smoke.json),
  [`full.json`](./baselines/full.json), and
  [`holdout.json`](./baselines/holdout.json)), and
  permanent accepted-ADR comparison snapshots or non-simulated companion
  reports under [`records/`](./records/README.md).

## Evaluation invariants (ADR 0008)

- **Eight separate dimensions:** Track **opening speed**, **durability**,
  **hosting cost**, **edit cost**, **fairness**, **attack survival**,
  **privacy**, and **ease of use** individually. **Never** collapse dimensions
  into one weighted or composite score. Keep inactive rollout stages tagged
  `status: "not_yet_active"`.
- **Separate `direct` and `tor` floors:** Evaluate direct and Tor profiles
  independently with their own baselines, targets, floors, and worst-seed
  bounds — never average them together.
- **Zero-tolerance safety invariants (100% of seeds, plus duplicate-seed trace
  determinism):**
  - `corrupt_accepted_count == 0`
  - Every honest host satisfies `durable_bytes <= budget` (and
    `live_bytes <= budget`)
  - `pinned_eviction_count == 0`

```sh
cargo run --locked -p collective-sim-cli -- smoke
./tools/check
```
