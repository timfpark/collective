# Veilid: An open-source, P2P, mobile-first, networked application framework

- **Source URL:** [veilid.com][veilid-home] (source code hosted at
  [gitlab.com/veilid/veilid][veilid-gitlab]; launch slides at
  [Launch-Slides-Veilid.pdf][veilid-slides])
- **HN discussion:** [HN item 37118124][hn-thread] (summarized in
  [discussion.md](./discussion.md); preceded by a pre-launch press thread at
  [HN item 37018404][hn-pre])
- **Release / HN discussion date:** Released August 2023 at DEF CON 31;
  discussed on HN August 14, 2023
- **Authors / Organization:** Cult of the Dead Cow (cDc) members Dildog and
  Medus4; stewarded by Veilid Foundation Inc.
- **Snapshot note:** The retrieved `veilid.com` homepage includes a later
  VeilidChat public beta banner (`2026-09-28`) alongside the original mascot
  ("Ellet") introductory video transcript covering the August 2023 launch.

## Overview

Unveiled at DEF CON 31 in August 2023 by Cult of the Dead Cow veterans Dildog
and Medus4, [Veilid][veilid-home] is an open-source, peer-to-peer application
development framework built around the slogan "Privacy is a human right." Its
goal is to remove centralized corporate and cloud intermediaries from everyday
online communication — eliminating servers that store, inspect, monetize, or
expose user messages to data breaches or government surveillance.

Rather than shipping a single closed messaging product, Veilid provides a
reusable Rust networking core (with Flutter, Python/JSON, and Cap'n Proto RPC
interfaces) so developers can build diverse privacy-preserving applications
that share one underlying peer-to-peer routing and storage mesh. Its flagship
demonstration application is VeilidChat.

## Technical architecture and key claims

Combining the `veilid.com` introduction with technical details surfaced during
the [Hacker News launch thread](./discussion.md), Veilid's design rests on five
pillars:

- **Shared, cross-application P2P node mesh.** Every Veilid-powered application
  embeds a node that helps relay encrypted traffic for the wider network.
  Different applications — regardless of size — share the same peer pool so
  every user strengthens routing capacity and anonymity sets for all other
  Veilid apps ("each node is a different app ... they all support each other").
- **Tor- and IPFS-inspired private routing and distributed storage.** Veilid
  describes its network as combining concepts similar to Tor (onion-style
  privacy routing and metadata protection) and IPFS (distributed peer storage),
  aiming for substantially lower latency than Tor while keeping relay nodes
  unable to read traffic.
- **Upgradable end-to-end encryption without a blockchain.** All traffic and
  payloads are end-to-end encrypted with an explicitly upgradable crypto suite.
  Crucially, Veilid rejects blockchains and cryptocurrency tokens altogether,
  distancing itself from Web3 monetization models.
- **Mobile-first networking engineering.** Rather than referring to native
  Swift/Kotlin SDKs, "mobile-first" denotes protocol-level resilience to
  consumer mobile realities: fluctuating and switching network interfaces,
  carrier-grade NAT (CGNAT) and hostile firewalls (using known peer nodes to
  coordinate hole punching), and battery/thermal discipline so phones do not
  become "hand warmers."
- **Rust core with multi-language bindings.** Written in Rust for memory safety
  and cross-platform portability, Veilid ships Flutter bindings (powering
  VeilidChat), uses Cap'n Proto for RPC, and exposes a JSON API (with Python
  bindings first out of the gate) so external languages can drive local nodes.

## Scope, limitations, and stated trade-offs

- **Early-stage launch readiness and small network latency.** At the August
  2023 DEF CON launch, VeilidChat's GitLab repository was still gated behind a
  private login wall while the team recovered from launch crunch, and no
  network performance benchmarks were yet published (with small initial node
  counts meaning geographically close peers could still route across
  continents).
- **Open questions on Sybil/DoS hardening and host liability.** The homepage
  presents an accessible consumer-oriented overview but omits deep threat-model
  details on how an open, non-tokenized DHT resists well-resourced Sybil,
  tarpit, and volumetric DoS attacks, how node operators are insulated from
  strict legal liability if adversaries plant illegal content, and whether
  ephemeral post-quantum cryptography or core forward secrecy are planned.
- **Implementation-led rather than standards-led.** Critics noted that Veilid
  centered on its Rust implementation and Cap'n Proto RPC rather than an
  independent wire-level binary specification, trading multi-implementation
  neutrality for faster shipping and generated language bindings.

## Relevance to Collective

Veilid shares strong cultural and technical overlap with Collective — Rust
implementation, explicit rejection of blockchains, privacy seriousness, and
peer-to-peer design — while illuminating several contrasts and hard problems
([project goals][readme]):

- **Dedicated storage durability vs. general communication framework.** Veilid
  is a general-purpose real-time communication and app-routing framework;
  Collective focuses narrowly on durable, local-first, versioned storage of
  shared Merkle DAG collections ([ADR 0001][adr-0001], [ADR 0002][adr-0002],
  [ADR 0013][adr-0013]).
- **Wire specs and transport seams vs. single-implementation RPC.** Whereas
  Veilid drew criticism for tying its protocol tightly to Rust and Cap'n Proto,
  Collective separates published, language-neutral stored-format byte specs and
  test vectors from narrow transport-independent service interfaces (supporting
  direct TCP and isolated Tor over HTTP/1.1) ([ADR 0004][adr-0004],
  [ADR 0006][adr-0006], [ADR 0009][adr-0009]).
- **Explicit threat model for host liability, Sybil/abuse, and Tor.** The
  sharpest critiques of Veilid — unclear DoS/Sybil resistance, strict host
  liability for planted illegal content, and relying on an unmeasured custom
  anonymity mesh — reinforce Collective's choice to reuse bridged Tor for
  optional network privacy, separate Public Commons from Private Community
  pools, apply at-rest storage blinding, and document cohort-safe abuse
  defenses explicitly ([ADR 0012][adr-0012]).
- **Empirical performance and churn testing before claims.** Veilid launched
  without benchmarks on latency or churn. Collective's deterministic simulator
  and eight-dimension scorecard enforce measurable floors and targets across
  both direct and Tor topologies before promoting protocol changes
  ([ADR 0005][adr-0005], [ADR 0008][adr-0008]).

[veilid-home]: https://veilid.com/
[veilid-gitlab]: https://gitlab.com/veilid/veilid
[veilid-slides]: https://veilid.com/Launch-Slides-Veilid.pdf
[hn-thread]: https://news.ycombinator.com/item?id=37118124
[hn-pre]: https://news.ycombinator.com/item?id=37018404
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
