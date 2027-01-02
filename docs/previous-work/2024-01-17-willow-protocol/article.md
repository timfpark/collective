# Willow Protocol

- **Source URL:** [Willow Protocol homepage][article-source]
- **HN discussion:** [HN item 39026791][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** Specification published January 17, 2024
- **HN discussion date:** January 17, 2024
- **Author / Organization:** worm-blossom (Aljoscha Meyer at TU Berlin and
  collaborators from Earthstar), funded by NLnet's NGI Assure Fund (European
  Commission Next Generation Internet grant 957073), with additional support
  from sponsors including Iroh (`iroh.computer`)
- **Status note:** Living specification suite with TypeScript and Rust
  implementations (including collaboration with the Earthstar and Iroh teams).

## Overview

Willow is a modular family of peer-to-peer data storage and synchronization
protocols designed for independent, user-hosted "digital spaces" that scale
"up, down, and sideways." Rather than placing all data into one global network
or append-only log, Willow scopes storage to isolated namespaces hosted on
participants' own hardware, requiring explicit consent before any device stores
data for a space.

Data is organized hierarchically like files and folders, works offline with
eventual consistency, and can move across arbitrary transports — from Internet
connections to physical media such as USB drives. A defining design goal of
Willow is supporting **truly destructive editing** and **actual deletion**
without forcing distributed data structures to grow without bound.

## Technical architecture and key claims

The Willow specification suite is decomposed into four main protocols:

- **Willow (core data model):** An eventually consistent, offline-capable
  key-value / path-structured store for arbitrary binary payloads. Unlike
  purely append-only or immutable content-addressed logs, Willow supports
  end-to-end encryptable entries alongside destructive updates and prefix-based
  deletion so overwritten or deleted data can be reclaimed rather than kept
  indefinitely as tombstones.
- **Meadowcap (access control):** A capability-based authorization system for
  fine-grained permissions without a central authority or hardcoded identity
  model. Meadowcap distinguishes two governance modes: **owned namespaces**
  supporting top-down moderation, and **communal namespaces** supporting
  bottom-up peer networks.
- **Confidential Sync (synchronization):** An encrypted, streaming,
  man-in-the-middle-resistant sync protocol engineered for low ("dainty")
  bandwidth and memory usage. It synchronizes only entries that a peer is both
  interested in and authorized to access (leveraging range-based set
  reconciliation, as noted in Iroh's co-design feedback).
- **Drop Format (offline transport packaging):** A single-file encrypted
  container format for Willow datasets, enabling asynchronous delivery over any
  channel — sneakernets, email, FTP servers, messaging apps, or dead drops.

The worm-blossom authors also publish companion building blocks alongside
Willow: **Bab** (a verifiable streaming hash function), **sneakerweb** (a
physical-media transport model), and **ufotofu** (symmetric Rust sinks and
streams).

## Scope, limitations, and stated trade-offs

- **Parameterized ("higher-order") specification:** As highlighted in Willow's
  data-model documentation and debated on Hacker News, Willow leaves key
  concrete choices — such as namespace identifier types, cryptographic
  primitives, and wire encodings — as parameters. Instantiating Willow with
  different parameter sets produces non-interoperable protocols unless both
  ends agree on the same concrete instantiation.
- **Specification-first posture:** The landing page presents a protocol family
  and specifications rather than a turnkey end-user application; concrete
  adoption relies on downstream implementations (such as Earthstar in
  TypeScript and Iroh's work-in-progress Rust implementation).
- **Bounded deletion vs. physical copyability:** While Willow's destructive
  editing and prefix pruning allow cooperating peers to reclaim space and stop
  replicating deleted entries, no network protocol can force a malicious peer
  that has already read data to erase private copies.
- **No global discovery layer assumed:** Spaces are independent and consent
  gated, deliberately avoiding a single global DHT namespace and leaving peer
  discovery and transport routing to specific deployments.

## Relevance to Collective

Willow sits very close to Collective's problem space — decentralized,
consent-based, offline-capable storage with fine-grained access control and
transport independence ([project goals][readme]) — making both its alignments
and divergences instructive:

- **Shared principles:**
  - *Explicit storage consent and scoped spaces:* Willow's rule that only
    consented devices store a space directly mirrors Collective's safe reader
    default (`0 B` donated) and explicit collection/community boundaries
    ([ADR 0001][adr-0001], [ADR 0011][adr-0011], [ADR 0012][adr-0012]).
  - *Capability-based access control without a central authority:* Meadowcap's
    identity-agnostic capabilities align with Collective's bearer `ObjectRef`
    capabilities and anonymous access envelopes ([ADR 0010][adr-0010]).
  - *Transport independence and sneakernet bundles:* Willow's Drop Format
    parallels Collective's transport-independent seam ([ADR 0006][adr-0006])
    and offline file grants/bundles ([ADR 0011][adr-0011]).
  - *Scoped replication over global DHTs:* Keeping replication inside a space's
    participants rather than publishing every chunk globally matches
    Collective's shard-level replication over chosen collections
    ([ADR 0014][adr-0014]).
- **Key architectural divergences:**
  - *Concrete byte specs vs. higher-order parameterization:* Where Willow
    defers wire encodings and concrete parameter choices, Collective locks down
    authoritative stored-format byte specs, self-describing CIDs, and test
    vectors ([ADR 0004][adr-0004], [ADR 0009][adr-0009]) so independent
    implementations interoperate out of the box without parameter mismatch.
  - *Immutable Merkle DAG editions + GC vs. destructive in-place deletion:*
    Willow emphasizes destructive overwriting and prefix pruning inside a
    mutable key-value store. Collective preserves immutable, content-addressed
    Merkle DAG editions ([ADR 0002][adr-0002]) with separate commit chaining
    and signed heads ([ADR 0013][adr-0013]), reclaiming storage through local
    retention policies and garbage collection while keeping cryptographic
    tamper-evidence and verifiable history intact.

[article-source]: https://willowprotocol.org/
[hn-thread]: https://news.ycombinator.com/item?id=39026791
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
