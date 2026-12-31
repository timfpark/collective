# Garage: Open-source distributed S3 object storage

- **Source URL:** [Garage homepage][article-source]
- **HN discussion:** [HN item 41013004][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** Living project homepage (fetched snapshot includes funding
  updates through 2025; HN discussion posted July 20, 2024)
- **HN discussion date:** July 20, 2024
- **Author / Organization:** Deuxfleurs (French non-profit experimental hosting
  collective); AGPL-licensed open source; publicly funded via EU Horizon /
  NLnet grants (NGI POINTER 2021–2022, NGI0 Entrust 2023–2024, NGI0 Commons
  Fund 2025)
- **Status note:** Active production-deployed open-source project (`git`
  repository at Deuxfleurs with a GitHub mirror).

## Overview

Garage is an open-source, Amazon S3-compatible distributed object store built
by the Deuxfleurs collective to run reliably **outside traditional
datacenters** — across heterogeneous, second-hand machines connected over the
public Internet rather than a dedicated low-latency backbone.

Motivated by self-hosting and horizontal collective infrastructure without the
ecological and financial costs of commercial cloud datacenters, Garage aims to
make geo-distributed data resiliency practical for small teams and system
administrators. It ships as a single self-contained Linux binary designed to
tolerate network partitions, high latency, hardware failures, and operator
mistakes while plugging directly into existing S3-compatible applications.

## Technical architecture and key claims

- **Zone-aware chunk replication:** Stored data is split into chunks and
  replicated across three distinct availability zones (each zone containing one
  or more servers) so clusters survive machine, disk, and site failures.
- **Distributed systems foundations:** Garage explicitly draws on three classic
  distributed-systems results:
  - *Amazon Dynamo* (DeCandia et al.) for highly available, eventually
    consistent key-value storage over unreliable networks.
  - *Conflict-Free Replicated Data Types / CRDTs* (Shapiro et al.) for
    coordination-free cluster metadata convergence (avoiding strong-consensus
    Raft failure modes across WAN links).
  - *Maglev consistent hashing* (Eisenbud et al.) for fast, balanced request
    and data routing across heterogeneous nodes.
- **Operator-friendly, minimal footprint:** Garage distributes a single,
  dependency-free binary targeting standard Linux distributions and keeps
  minimum per-node requirements intentionally low:
  - *CPU:* Any x86_64 processor from the last decade, or ARMv7 / ARMv8.
  - *Memory:* 1 GB RAM.
  - *Disk:* At least 16 GB, supporting heterogeneous second-hand hardware.
  - *Network:* Up to 200 ms latency and at least 50 Mbps bandwidth across sites.
- **Drop-in Amazon S3 ecosystem compatibility:** By implementing the Amazon S3
  HTTP API, Garage serves static websites, acts as a backup target, and works
  out of the box with widely used self-hosted software including Nextcloud,
  Element, Cyberduck, Mastodon, `rclone`, and PeerTube.

## Scope, limitations, and stated trade-offs

- **Trusted collective cluster model, not open untrusted P2P:** Garage is
  engineered for unreliable hardware and residential/WAN networks operated by a
  trusted administrator or collective — not mutually untrusting anonymous peers
  on an open network.
- **Eventual consistency and object-store semantics:** Following Dynamo and
  CRDT principles, Garage favors uptime, partition tolerance, and simplicity
  over strict POSIX filesystem guarantees or strong linearizable consensus.
- **Deliberate feature minimalism:** Rather than matching every enterprise S3
  or MinIO feature (such as complex IAM policy engines or native cloud bucket
  mirroring), Garage prioritizes low resource usage, operational safety, and
  reliable replication across heterogeneous nodes (with zone-mirroring capacity
  bounded by layout constraints across zones).
- **Mandatory S3/SigV4 surface:** Adopting the S3 API buys immediate ecosystem
  compatibility at the cost of carrying S3's authentication protocol (AWS SigV4)
  and flat key-value abstractions rather than a minimal custom blob or
  content-addressed API.

## Relevance to Collective

Garage's origin story — a non-profit collective building durable distributed
storage across unreliable, heterogeneous home and community machines — shares
deep philosophical overlap with Collective ([project goals][readme]) while
illuminating key design boundaries:

- **Resilience on modest, heterogeneous, WAN-connected hardware:** Garage
  proves that lightweight, single-binary Rust storage daemons can achieve
  strong durability over high-latency (200 ms) public Internet links and 1 GB
  second-hand machines. Collective targets similar participant hardware while
  extending the model to intermittent, untrusted, or partially trusted peers
  with bounded storage budgets ([ADR 0001][adr-0001], [ADR 0004][adr-0004],
  [ADR 0008][adr-0008]).
- **Explicit content addressing and blind hosting vs. trusted S3 buckets:**
  While Garage deduplicates chunks internally behind a mutable S3 key-value API
  for trusted operators, Collective exposes immutable, self-describing
  content-addressed objects ([ADR 0002][adr-0002], [ADR 0009][adr-0009]) with
  visible links beside encrypted opaque payloads ([ADR 0003][adr-0003],
  [ADR 0010][adr-0010]). That allows untrusted peers — not just a single
  trusted collective — to store, verify, and replicate shards
  ([ADR 0014][adr-0014]) without reading plaintext.
- **Coordination-free convergence over Raft:** Garage's choice of CRDT-based
  metadata convergence over Raft reinforces Collective's avoidance of brittle
  global consensus protocols; immutable content-addressed objects and signed
  collection heads ([ADR 0013][adr-0013]) likewise tolerate partitions and
  offline operation cleanly.
- **Ecosystem interfaces and single-binary ergonomics:** Garage's popularity
  with operators highlights the value of a single self-contained binary and
  pragmatic client compatibility — matching Collective's single `collective`
  binary and tiered filesystem access goals ([ADR 0011][adr-0011]).

[article-source]: https://garagehq.deuxfleurs.fr/
[hn-thread]: https://news.ycombinator.com/item?id=41013004
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
