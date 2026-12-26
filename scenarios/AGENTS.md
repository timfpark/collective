# Working in `scenarios/`

Follow the [repository guidance](../AGENTS.md) and
[`scenarios/README.md`](./README.md). This directory holds versioned
deterministic simulation manifests and calibrated network profiles governed by
[ADR 0005](../docs/adrs/0005-deterministic-simulated-network.md) and
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md).

## Versioned manifests and calibrated profiles

- Keep scenario manifests ([`smoke/`](./smoke/README.md), future `full/` and
  `holdout/`) and link profiles ([`profiles/`](./profiles/README.md)) in
  explicitly versioned JSON (`schema_version: 1`) consumable by
  [`collective-sim-cli`](../crates/collective-sim-cli/README.md).
- Anchor link, NAT, churn, and 6-hop Tor circuit parameters
  ([`direct.json`](./profiles/direct.json), [`tor.json`](./profiles/tor.json))
  to documented real-world sources. Keep direct and Tor profiles distinct —
  never average them together.
- Keep future `holdout/` scenarios disjoint from everyday tuning so agents and
  contributors cannot overfit protocol changes to smoke seeds.

## Provenance hashes and standalone re-baseline PRs

`collective-sim-cli compare` enforces exact SHA-256 provenance compatibility
against locked baselines in
[`scorecard/baselines/`](../scorecard/baselines/README.md):

- Editing any scenario manifest changes `scenario_manifest_sha256`.
- Editing any link profile changes `link_profile_sha256`.
- **Never mix scenario or profile edits with protocol or storage changes in the
  same PR.** Land scenario/profile updates in a standalone re-baseline PR
  (paired with the corresponding baseline refresh under
  [`scorecard/`](../scorecard/AGENTS.md)) per
  [ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md).

```sh
cargo run --locked -p collective-sim-cli -- smoke
./tools/check
```
