# Show HN: Freenet, a peer-to-peer platform for decentralized apps

- **Source URL:** [Freenet homepage][freenet-home] (supplemented by the
  Show HN post text in [HN item 48223362][hn-thread])
- **HN discussion:** [HN item 48223362][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** Live homepage snapshot (May–July 2026); Show HN launch
  post May 21, 2026
- **HN discussion date:** May 21, 2026
- **Author / Organization:** Ian Clarke (`sanity`), Freenet Project Inc.
  (501(c)(3) nonprofit founded in 2001)
- **Status note:** This entry covers the May 2026 Show HN launch of the
  ground-up Rust/WebAssembly redesign (formerly codenamed Locutus; the earlier
  Java Freenet network continues separately as [Hyphanet][hyphanet]). For the
  later 1.0 milestone, see the December 2026 Freenet 1.0 entry.

## Overview

In May 2026, Ian Clarke introduced the live, ground-up Rust redesign of
Freenet on Hacker News after roughly five years of development and five months
of live network operation (running since December 2025). The homepage and
Show HN post position Freenet as a server-free peer-to-peer platform for
decentralized applications — shifting the mental model from the original
Freenet's decentralized static file store ("shared hard drive") to a global
"shared computer" capable of hosting interactive, real-time web applications
without cloud infrastructure, central operators, or platform terms of service.

Users run a local Freenet peer (a ~10 MB desktop binary) and access
applications through a standard web browser. Applications are fetched from the
network itself as single-page web apps, but instead of talking to datacenter
APIs, they communicate with the local peer over a local WebSocket connection.
The launch highlights **River** (decentralized group chat) as the flagship
early application, alongside **Delta** (a decentralized CMS), experimental
Git hosting (`freenet-git`), games, and **Atlas** (a search and discovery
directory then under development).

## Technical architecture and key claims

- **WebAssembly contracts as keys in a global key-value store:** Freenet
  models network state as a decentralized key-value store where each key is a
  WebAssembly (Wasm) contract identified by the hash of its Wasm code plus
  contract parameters (generalizing Freenet's earlier Signed-Subspace Keys).
  The contract defines what state values are valid, how mutations are
  authorized, and how state synchronizes across peers.
- **Commutative state merging and summary/delta sync:** Rather than running
  global consensus or a blockchain, every contract must implement a
  commutative merge operation so concurrent state updates converge regardless
  of arrival order (closely analogous to state-based CRDTs). Peers exchange
  contract-defined compact *summaries* and compute minimal *deltas* containing
  only missing updates. The post describes updates as spreading through the
  network "like a virus," claiming global state convergence in roughly two
  seconds or less for subscribed peers.
- **Small-world ring topology over encrypted UDP:** Peers self-organize by
  location on a ring into a small-world routing graph so requests locate
  contracts in a small number of hops without broadcast flooding. Transport
  uses a custom encrypted UDP protocol, with introductory *gateways* providing
  initial inbound-UDP bootstrapping before peers form direct network
  connections.
- **Browser UX with local contracts and delegates:** Developers write apps
  using Rust and TypeScript and deploy them directly to the peer network.
  Browser UIs run locally and interact with network *contracts* and local
  *delegates* over WebSockets, aiming to feel like conventional web apps
  without server bills or central control.
- **Nonprofit funding and Ghost Keys:** Development is funded by grants and
  donations to Freenet Project Inc., a 501(c)(3) nonprofit. Donors can obtain
  a **Ghost Key**, an anonymous cross-app identity intended as one initial
  mechanism for bootstrapping reputation and curbing abuse across Freenet
  applications.

## Scope, limitations, and stated trade-offs

- **No built-in network-layer anonymity:** Unlike the legacy Java Freenet
  (now Hyphanet), this redesign does not mandate a single network-wide
  anonymity protocol. Instead, it leaves anonymity to optional pluggable
  services (such as mixnets or onion routing) built on top of contracts and
  delegates so applications can choose their own latency and privacy
  trade-offs.
- **No global consensus or double-spend prevention:** Because contract state
  converges eventually without strict global ordering, the design suits group
  chat, blogs, and social apps, but cannot natively support transactional
  ledgers or cryptocurrencies without an external consensus layer.
- **Desktop-only at launch:** Convenient installers exist for major desktop
  operating systems, but mobile is unsupported beyond experiments — largely
  due to iOS restrictions on embedded WebAssembly execution and background
  mobile bandwidth concerns. There is not yet a browser-only mode without
  installing a peer.
- **Bootstrap and reputation centralization:** Introductory UDP gateways are
  initially operated by the Freenet team (with planned decentralization), and
  donation-issued Ghost Keys are explicitly acknowledged as a centralized
  bootstrap option pending broader Web-of-Trust or other reputation sources.
- **Traffic-analysis exposure and contract size bounds:** The custom encrypted
  UDP transport does not yet defend against deep packet inspection (DPI) or
  statistical timing analysis by state-level censors, and contract payloads
  are currently small (under a few megabytes) rather than designed for large
  archival datasets.

## Relevance to Collective

Freenet's May 2026 redesign sits in adjacent peer-to-peer territory to
Collective ([project goals][readme]) while making sharply different bets on
scope and data semantics:

- **Mutable app runtime vs. immutable archival DAGs:** Freenet targets
  low-latency, mutable real-time application state via arbitrary Wasm merge
  contracts, whereas Collective focuses on durable, verifiable, offline-first
  datasets represented as immutable content-addressed Merkle DAGs
  ([ADR 0001][adr-0001], [ADR 0002][adr-0002], [ADR 0013][adr-0013]).
  Collective avoids executing untrusted peer-supplied code inside storage
  hosts, keeping hosts strictly blind and schema-agnostic
  ([ADR 0003][adr-0003]).
- **Pluggable privacy vs. explicit two-posture threat model:** Both projects
  avoid forcing a single costly anonymity layer onto every workload.
  Collective makes that boundary explicit up front with distinct Public
  Commons and Private Community postures, capability-encrypted datasets,
  at-rest storage blinding, and optional isolated Tor transport rather than
  deferring privacy to future application-layer services
  ([ADR 0006][adr-0006], [ADR 0010][adr-0010], [ADR 0012][adr-0012]).
- **Global app pool vs. explicit shard-level preservation:** Freenet peers
  automatically pool surplus storage and bandwidth for contracts routed near
  their ring location, whereas Collective scopes replication to verifiable
  shards of collections and communities participants explicitly choose to
  preserve ([ADR 0011][adr-0011], [ADR 0014][adr-0014]).

[freenet-home]: https://freenet.org/
[hn-thread]: https://news.ycombinator.com/item?id=48223362
[hyphanet]: https://www.hyphanet.org/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
