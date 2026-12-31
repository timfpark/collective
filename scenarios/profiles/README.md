# Calibrated network and host profiles

This directory holds calibrated network and host behavior profiles — such as
broadband, fiber, mobile, **network address translation (NAT)**, Tor-like
links, and host churn — shared across simulation scenarios
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Profiles

- [`direct.json`](./direct.json) — direct clearnet profile covering asymmetric
  home broadband (100 Mbps down / 15 Mbps up), symmetric institutional fiber
  (1 Gbps), lossy mobile cellular behind carrier-grade NAT, and residential
  NAT-restricted outbound-only branches.
- [`tor.json`](./tor.json) — 6-hop Tor onion-service profile modeling initial
  circuit setup delay amortized by circuit reuse, 60 s idle expiry and
  10-minute lifetime rotation, 250 ms base RTT, 2 MB/s per-circuit throughput
  cap, and NAT-crossing inbound reachability across all cohorts.
- [`dual.json`](./dual.json) — mixed dual-transport profile for Full ADR and
  Holdout evaluations combining direct clearnet (`direct`, `broadband`),
  NAT-restricted outbound-only (`nat_broadband`), Tor-only (`tor`, `mobile`),
  and dual-transport institutional fiber (`fiber`) cohorts in one scenario.

Each profile embeds documented real-world parameter sources per
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md). Any
parameter recalibration updates `link_profile_sha256` and requires a
standalone re-baseline PR per
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
