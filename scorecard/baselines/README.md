# Scorecard baselines

This directory stores authoritative canonical JSON **baselines** (locked
reference measurements for each scenario tier and link profile) against which
candidate protocol and storage changes are evaluated on paired simulation seeds
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Baselines

- [`smoke-stage1.json`](./smoke-stage1.json) — authoritative Stage 1 PR smoke
  baseline recorded from the untouched Stage 1 implementation over
  [`scenarios/smoke/stage1-opening-speed.json`](../../scenarios/smoke/stage1-opening-speed.json)
  across both `direct` and `tor` profiles on paired seeds `1000..=1004`, stored
  in canonical sorted-key JSON with exact integer raw measurements and SHA-256
  provenance hashes.

Update baselines only in standalone re-baseline PRs or accepted ADRs that
ratchet baselines and floors
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).
