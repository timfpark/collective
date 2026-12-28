# Locutus: A platform for building decentralized apps

- **Source URL:** [github.com/freenet/locutus][locutus-repo] (April 2022
  README at commit `a8d707c4c5dbad1df8c0f2c535666bb3dd145a71`)
- **HN discussion:** [HN item 30979002][hn-thread] (summarized in
  [discussion.md](./discussion.md))
- **Article date:** April 2022 (early pre-prototype README)
- **HN discussion date:** April 10, 2022
- **Author / Organization:** Ian Clarke (`sanity31415`) and the Freenet Project
- **Status / redirect note:** `github.com/freenet/locutus` now redirects to
  [github.com/freenet/freenet-core][freenet-core]. As foreshadowed in section 5
  of the README ("Locutus is the development name for this software; it will
  probably change before launch"), Locutus was subsequently renamed Freenet
  (while the legacy Java Freenet network was renamed Hyphanet).

## Overview

Introduced in April 2022 by Freenet creator Ian Clarke, Locutus proposed a
Rust- and WebAssembly-based peer-to-peer platform for building decentralized
alternatives to dominant centralized Internet platforms. Motivated by concern
that a handful of private companies control the modern "public square," the
project aimed to make decentralized apps approachable for mainstream web
developers — supporting familiar frontend frameworks such as React and Vue.js
while offering gateways ("bridges") to legacy services like traditional email
(e.g., via `@freenet.org`).

Target reference applications listed in the README spanned decentralized email,
microblogging (Twitter/Facebook-style feeds), instant messaging, online
commerce, discussion forums, video discovery, and search. An initial prototype
was targeted for May 2022 under a dual Apache-2.0 / MIT license.

## Technical architecture and key claims

Synthesizing the April 2022 README and Ian Clarke's clarifying answers in the
[Hacker News thread](./discussion.md), Locutus centered on a programmable
distributed key-value store:

- **Small-world DHT with organic sharding.** Locutus reused the
  [small-world routing algorithm][small-world-paper] from the original Freenet
  design. Joining peers receive a scalar location in `[0.0, 1.0]`, and each
  contract's location is derived from a hash of its contract code. Peers store
  contracts close to their own location, while popular contracts get cached
  more widely across the network — providing popularity-driven "organic"
  sharding and auto-scaling without replicating all computation globally.
- **WebAssembly cryptographic contracts with mutable state.** Unlike
  append-only logs or pure immutable content stores, every key in Locutus is a
  cryptographic contract consisting of WebAssembly bytecode plus arbitrary
  configuration parameters (e.g., chat room name, owner, or signing public
  key). The associated value is the contract's mutable *state*. The contract
  defines what states are valid, which transitions are allowed (for example,
  appending messages only if validly signed by an authorized keypair), and how
  divergent states merge after a partition.
- **Eventual consistency via verifiable computation.** Rather than running
  global Byzantine consensus, state updates propagate virally among peers
  hosting a contract. Every peer verifies state validity against the contract
  before and after updates, and automatically merges mismatched states when
  re-syncing.
- **Composable trust components.** The README highlighted two foundational
  decentralized services meant to be reused across apps:
  - *Reputation system:* A cryptographically secured, decentralized feedback
    layer conceptually akin to Freenet's [Web of Trust][wot] plugin, intended
    for spam prevention in messaging/email and fraud prevention in commerce.
  - *Arbiters:* Reputation-backed trusted services that attest to specific
    facts — such as confirming a contract's state at a given timestamp or
    verifying transactions on external blockchains (Bitcoin, Ethereum,
    Solana) — enabling payment or anti-double-spend flows without turning
    Locutus itself into a blockchain.
- **Cross-platform runtime and client interface.** Implemented in Rust for
  desktop and mobile operating systems, exposing a WebSocket API so both
  browser frontends and native non-browser clients can interact with local
  nodes.

## Scope, limitations, and stated trade-offs

- **Cache and distribution layer, not durable storage.** Crucially, Clarke
  clarified in the launch thread that Locutus behaves like a distributed cache
  rather than long-term archival storage: unpopular data can drop out of the
  network when nobody requests it. Long-term retention remains the publisher's
  responsibility (re-inserting evicted state as needed), contrasting with
  dedicated storage projects like Filecoin.
- **Early pre-prototype documentation.** At the time of the April 2022 post,
  the README was high-level and lacked an inline programming-model tutorial
  (requiring readers to inspect repository source files and GitHub issue `#9`
  to understand the contract API).
- **Separate goals from classic Freenet.** Clarke noted that Locutus was not a
  Rust rewrite of classic anonymous Freenet, but a distinct platform borrowing
  Freenet's small-world DHT topology and Web-of-Trust ideas for general
  interactive apps.
- **Reputation as spam defense remains unproven at scale.** Relying on a
  decentralized reputation graph to stop spam and fraud (and arbiters for
  external state) carries well-known bootstrap, Sybil, and social-graph
  trade-offs not yet demonstrated in the pre-prototype stage.

## Relevance to Collective

Locutus illustrates a deliberate architectural fork in the road compared with
Collective ([project goals][readme]):

- **Durable, versioned storage vs. ephemeral app cache.** Locutus explicitly
  treats the network as an ephemeral distribution cache and leaves long-term
  retention to individual publishers. Collective solves the opposite problem:
  durable, local-first preservation and evolution of shared collections where
  participants explicitly budget local disk to retain verifiable editions and
  shards offline ([ADR 0001][adr-0001], [ADR 0002][adr-0002],
  [ADR 0014][adr-0014]).
- **Immutable Merkle DAG commits vs. mutable contract state.** Locutus puts
  mutable state inside executable WebAssembly contracts. Collective keeps hosts
  completely schema-agnostic and non-executing — verifying bare CIDs and
  visible links over immutable Merkle DAGs while expressing living collections
  through separate immutable commits and signed mutable heads with
  anti-rollback checks ([ADR 0003][adr-0003], [ADR 0013][adr-0013]).
- **Standalone stored formats over runtime-coupled contracts.** Collective
  anchors long-term interoperability in language-neutral byte specs and
  self-describing CIDs/codecs so archived datasets decode offline decades later
  without executing third-party contract code ([ADR 0004][adr-0004],
  [ADR 0009][adr-0009]).
- **Shared Rust + clean transport separation.** Both systems choose Rust for
  safe native execution across platforms, while Collective further isolates
  storage and transport behind narrow runtime-neutral contracts to enable
  deterministic large-scale simulation ([ADR 0005][adr-0005],
  [ADR 0006][adr-0006], [ADR 0007][adr-0007]).

[locutus-repo]: https://github.com/freenet/locutus
[freenet-core]: https://github.com/freenet/freenet-core
[hn-thread]: https://news.ycombinator.com/item?id=30979002
[small-world-paper]: https://freenetproject.org/assets/papers/lic.pdf
[wot]: http://www.draketo.de/english/freenet/friendly-communication-with-anonymity
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0007]: ../../adrs/0007-workspace-layout-and-dependency-rules.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
