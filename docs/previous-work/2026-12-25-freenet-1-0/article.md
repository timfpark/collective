# Freenet 1.0 announcement

- **Source URL:** [Freenet 1.0 news post][freenet-1-0]
- **HN discussion:** [HN item 51052051][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** December 25, 2026
- **HN discussion date:** December 25, 2026
- **Author / Organization:** Ian Clarke, Founder, Freenet Project Inc.
  (501(c)(3) nonprofit founded in 2001)
- **Status note:** Marks the 1.0 stability milestone for the Rust/WebAssembly
  Freenet redesign after one full year of live network operation (succeeding
  the earlier May 2026 Show HN launch; the legacy Java Freenet network
  continues separately as [Hyphanet][hyphanet]).

## Overview

On December 25, 2026, Ian Clarke announced **Freenet 1.0**, pitching the
platform as a "decentralized replacement for the World Wide Web" that lets
developers publish real-time applications without servers and without giving
any operator — including the app's own author — inherent control over users.

Following a full year of live network operation focused on bug fixes,
performance work, and observing real-world routing and synchronization
behavior, the 1.0 release opens Freenet to a broader audience while offering
two onboarding paths: trying applications in a standard browser through a
Freenet-hosted public gateway, or downloading and running a local node.

## Technical architecture and key claims

- **Serverless browser and native-API access:** Users reach Freenet
  applications through a normal web browser or native clients communicating
  with Freenet's local API, aiming to match conventional web ergonomics while
  eliminating centralized servers.
- **Demand-scaled peer resource pooling:** Every node operator contributes a
  share of bandwidth, local storage, and CPU. Developers publish an app once
  to the network, and users load it directly from peers. As an application
  gains users, additional peers cache and serve its data so network capacity
  scales organically with demand.
- **Backwards-compatibility guarantee for 1.0:** The post defines 1.0
  specifically as a developer stability commitment: Freenet will keep
  evolving its **contract** and **delegate** interfaces, but in ways that
  preserve backwards compatibility with contracts already deployed on the
  live network.
- **Ecosystem of 180+ community-built apps:** To demonstrate breadth beyond
  early demos, the announcement points to **Atlas** (a Freenet-hosted
  discovery directory indexing over 180 applications) and highlights concrete
  examples across categories:
  - *Communication and publishing:* **River** (group chat), **Fora** (forums
    and imageboards), **Freebird** (microblogging), and dozens of independent
    blogs and publications.
  - *Interactive and utility apps:* **FreeChess** and **VoxRedux** (a shared
    3D voxel world), **FreePlace** (collaborative pixel canvas), **FreeHole**
    (encrypted file transfer), and **clover-search** (search).
- **Nonprofit backing:** Freenet Project Inc. reiterates its 501(c)(3)
  nonprofit status (founded 2001), inviting individual donations, grants, and
  community contributions via code, node hosting, and bug reports.

## Scope, limitations, and stated trade-offs

- **Explicitly still experimental:** Despite the 1.0 label, the announcement
  candidly acknowledges that Freenet remains experimental in many respects,
  pointing to open problems and planned improvements documented in its
  whitepaper and expecting undiscovered bugs to surface under wider usage.
- **Scale-dependent learning:** The post argues that certain failure modes in
  a decentralized network can only be observed once enough real users join,
  positioning 1.0 partly as a vehicle to attract the traffic needed to stress
  test routing and synchronization at larger scale.
- **Hosted gateway compromise for onboarding:** Offering a Freenet-operated
  web gateway lowers first-run friction for curious browsers, though full
  decentralization still requires users to download and run their own peer.
- **Omitted threat-model details in the launch post:** The announcement itself
  focuses on serverless app hosting and developer stability rather than
  spelling out anonymity boundaries, abuse handling, or host liability —
  topics relegated to the FAQ and whitepaper (and heavily scrutinized in the
  [HN discussion](./discussion.md)).

## Relevance to Collective

Freenet's 1.0 milestone highlights several strategic contrasts with Collective
([project goals][readme]):

- **Format stability discipline:** Freenet defines 1.0 around backwards
  compatibility for deployed contract and delegate interfaces. Collective
  encodes a similar discipline directly into its stored-format lifecycle by
  separating draft codec IDs from frozen durable byte specifications and
  cross-language test vectors before declaring durability
  ([ADR 0004][adr-0004], [ADR 0009][adr-0009]).
- **Demand-driven caching vs. intentional long-term preservation:** Freenet's
  "capacity grows with demand" model suits active real-time apps, but popular
  caching does not guarantee preservation for quiet archival datasets.
  Collective instead relies on explicit collection membership, verifiable
  shard manifests, and deterministic replication health monitoring to keep
  low-traffic archives durable ([ADR 0001][adr-0001], [ADR 0005][adr-0005],
  [ADR 0008][adr-0008], [ADR 0014][adr-0014]).
- **Testing scale in simulation before live-user stress tests:** Rather than
  relying primarily on live public adoption to uncover routing and sync bugs,
  Collective invests in a deterministic discrete-event simulator and
  eight-dimension scorecard to catch regressions across thousands of virtual
  hosts before shipping protocol changes ([ADR 0005][adr-0005],
  [ADR 0008][adr-0008]).
- **Up-front consent and threat-model clarity:** Offering a safe reader-only
  default (`0 B` donated) and stating privacy and host-liability boundaries
  directly in Day-1 workflows avoids the mismatch between headline marketing
  and FAQ caveats ([ADR 0011][adr-0011], [ADR 0012][adr-0012]).

[freenet-1-0]: https://freenet.org/about/news/freenet-1-0/
[hn-thread]: https://news.ycombinator.com/item?id=51052051
[hyphanet]: https://www.hyphanet.org/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
