# yggstore: Sharded, encrypted storage over Yggdrasil

- **Source URL:** [peterretief/yggstore README][yggstore-repo]
- **HN discussion:** [HN item 49988550][hn-thread] ("Sharded, encrypted
  storage between friends over Yggdrasil"; see
  [discussion summary](./discussion.md))
- **Article date:** Rolling repository README (fetched from `main`)
- **HN discussion date:** October 7, 2026
- **Author:** Peter Retief (`peter_retief`)
- **License / Status:** AGPL-3.0, explicitly marked experimental. Note that
  the repository README has evolved beyond the original HN title's pure
  friend-storage framing into a cooperative developer-and-client web/email
  hosting platform built on the same sharded encrypted storage layer.

## Overview

`yggstore` is an experimental open-source (AGPL-3.0) cooperative hosting and
distributed storage system designed to run on small, low-power devices without
requiring public IP addresses. Originally shared on Hacker News as "Sharded,
encrypted storage between friends over Yggdrasil," the repository README
describes a broader cooperative model in which developers host static websites,
web apps, and custom-domain email for themselves and their clients across
member-owned boxes.

Participants form a cooperative pool ("give storage or pay those who do") that
distributes encrypted pieces of hosted data across member machines. The goal
is resilience against local power outages, flaky residential networks, or
hardware loss without paying centralized cloud providers.

## Technical architecture and key claims

- **Overlay connectivity without public IPs:** Member devices connect across
  arbitrary networks without needing static public IP addresses. As indicated
  by the project name and HN title, peer connectivity builds on the
  [Yggdrasil][yggdrasil] encrypted IPv6 mesh overlay.
- **Encrypted sharded storage across peers:** Stored content is split into
  encrypted shards spread across cooperative member boxes so that losing any
  individual machine or suffering local power or network failures does not
  take hosted sites or data offline.
- **Writer-controlled deletion and local stub/key files:** As discussed in the
  linked [HN thread][hn-thread], the storage design holds decryption metadata
  in a local stub file on the writer's side and restricts shard deletion to
  the original writer.
- **Developer-friendly publishing and client features:** Beyond raw shard
  storage, the README describes hosting folders of HTML or Markdown as well as
  applications with code and data, supporting pre-publish previews and
  `git push` deployment. Client-facing features include custom-domain email,
  contact forms, and zero-install browser sign-in.
- **Cooperative resource model:** Rather than open anonymous hosting or
  cryptocurrency tokens, `yggstore` frames participation as a small trust-based
  cooperative where members either contribute storage hardware or pay members
  who do.

## Scope, limitations, and stated trade-offs

- **Experimental status and early trust assumptions:** The README marks the
  project experimental, and the author noted in the HN discussion that the
  concept is still early and modeled on high-trust, friend-oriented networks
  rather than adversarial open-internet deployments.
- **Orphaned shard accumulation:** Restricting shard deletion exclusively to
  the original writer prevents peers from maliciously wiping data, but creates
  an acknowledged garbage-collection gap: if a writer permanently loses their
  configuration or stub file, their unreadable shards can occupy space across
  other members' disks indefinitely.
- **Abuse and quota boundaries:** Because the initial model leans on social
  trust among friends or co-op members (with ideas such as a joining fee
  floated only informally), enforceable storage-budget caps, cryptographic
  access boundaries, and automated quota protection remain open design areas.
- **Limited public technical documentation in the README:** The top-level
  README is brief and delegates setup and architectural details to separate
  repository documentation (`docs/storage-box-guide.md`, `docs/README.md`).

## Relevance to Collective

`yggstore` targets a closely related real-world niche to Collective
([project goals][readme]) — small communities pooling spare local storage on
modest hardware to keep data durable without cloud lock-in — and highlights
several concrete design problems Collective addresses explicitly:

- **Shards, budgets, and garbage collection:** `yggstore`'s orphaned-shard
  problem underscores why Collective separates immutable content-addressed
  storage objects from verifiable shard manifests, explicit per-host storage
  budgets, and collection retirement/GC rules so hosts never accumulate
  unreclaimable dead data ([ADR 0001][adr-0001], [ADR 0002][adr-0002],
  [ADR 0014][adr-0014]).
- **Enforceable cryptography even inside friend groups:** While Collective
  supports trusted Private Community pools alongside Public Commons
  ([ADR 0012][adr-0012]), it still enforces strict blind-host boundaries and
  capability-based encryption rather than relying on informal social trust
  alone ([ADR 0003][adr-0003], [ADR 0010][adr-0010]).
- **Transport abstraction over mesh overlays:** Collective keeps its core
  protocol decoupled from any single overlay or NAT strategy behind a narrow
  peer transport interface ([ADR 0006][adr-0006]), allowing direct TCP,
  isolated Tor, or future mesh transports without changing stored formats or
  replication semantics.

[yggstore-repo]: https://github.com/peterretief/yggstore
[hn-thread]: https://news.ycombinator.com/item?id=49988550
[yggdrasil]: https://yggdrasil-network.github.io/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
