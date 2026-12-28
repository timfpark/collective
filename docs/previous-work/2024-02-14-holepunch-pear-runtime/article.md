# Holepunch Pear Runtime launch announcement

- **Source URL:** [Pear Runtime launch announcement][article-source]
  (originally submitted under `/news/...`, redirects to `/blog/...`)
- **HN discussion:** [HN item 39373960][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** February 13, 2024
- **HN discussion date:** February 14, 2024
- **Author / Organization:** Holepunch (a Tether-backed company; co-founder and
  Chief Strategy Officer Paolo Ardoino, CEO Mathias Buus Madsen)
- **Status note:** The submitted `/news/` URL now redirects (`HTTP 200` at
  final destination) to the `/blog/` URL on `pears.com`. The announcement is a
  press-release-style launch post rather than a technical specification.

## Overview

Holepunch announces the open-source launch of **Pear Runtime**, a peer-to-peer
application development platform built to let developers create and distribute
applications that communicate directly between user devices without relying on
centralized cloud servers.

The announcement frames Pear Runtime around two core promises: **economic
disruption of Web 2.0 hosting** — claiming developers can build scalable
applications with "zero server infrastructure costs, ever" so hosting bills do
not grow exponentially with user adoption — and **user data ownership**,
keeping communication private and unmediated by centralized datacenters.
Holepunch cites its own encrypted messaging and calling application, **Keet**,
as the flagship proof point already built on the runtime.

## Technical architecture and key claims

The launch article itself is written as a marketing announcement and provides
minimal low-level protocol detail, focusing instead on platform positioning:

- **Composable JavaScript P2P modules:** Holepunch describes its stack as a
  collection of "small javascript modules" (from the Hypercore / Holepunch
  ecosystem) bundled into an interoperable "peer-to-peer live data protocol"
  and runtime so developers can build apps ranging from VPNs and messaging
  tools (Keet) to envisioned P2P creator streaming, decentralized learning
  platforms, and censorship-resistant search engines.
- **Serverless direct connectivity:** Devices connect directly rather than
  routing traffic through centralized application servers, aiming to decouple
  application scale from developer-paid infrastructure costs.
- **Underlying components (inferred from companion docs during HN review):**
  Because the press release omits a technical overview, Hacker News readers
  reviewing Holepunch's module documentation summarized the actual stack as
  combining a distributed replicated log (Hypercore), DHT-based peer discovery
  (Hyperswarm), UDP holepunching for direct connections, a TCP-like transport
  layered over UDP, and WireGuard-style key-based encrypted routing.
- **Open-source licensing and funding:** The announcement emphasizes that Pear
  Runtime is open source and created by Holepunch, backed by stablecoin issuer
  Tether (with later site updates noting ongoing evolution across the Bare JS
  runtime, mobile OTA updates, and large-file transfer apps).

## Scope, limitations, and stated trade-offs

The announcement does not enumerate technical limitations or trade-offs; those
gaps were instead surfaced immediately by technical readers:

- **Absence of technical specification in the launch post:** No protocol
  diagrams, security/threat model, consistency semantics, NAT/relay bootstrap
  mechanics, or resource/bandwidth economics are presented in the article.
- **Unexamined "zero server cost" assumption:** Eliminating centralized
  application servers shifts bandwidth, storage, uptime, and NAT-traversal
  burden onto end-user devices and whatever bootstrap/DHT infrastructure keeps
  peers discoverable — trade-offs left unaddressed by the launch copy.
- **Browser and mobile runtime constraints:** Unlike web apps running inside a
  standard browser, Pear Runtime targets a downloadable JavaScript runtime
  (Hyperswarm lacks native browser transport support), and mobile P2P
  networking entails significant battery, roaming, and CGNAT challenges not
  discussed in the announcement.

## Relevance to Collective

Pear Runtime's launch and reception provide both architectural contrasts and
communication lessons for Collective ([project goals][readme]):

- **Honest infrastructure economics over "zero server" absolutes:** Collective
  targets durable preservation of shared datasets where intermittent laptops
  and NAT/CGNAT links are the norm. Rather than promising costless magic,
  Collective explicitly plans for bounded local storage limits
  ([ADR 0001][adr-0001]), opt-in storage donation ([ADR 0011][adr-0011]), and
  realistic network/churn modeling — including direct TCP and bridged Tor — in
  a deterministic simulator ([ADR 0005][adr-0005], [ADR 0008][adr-0008]).
- **Narrow, language-neutral storage vs. monolithic JS app runtime:** Pear
  Runtime pairs P2P networking with a custom JavaScript application execution
  environment. Collective deliberately keeps host, storage, and transport
  layers schema-agnostic and governed by language-neutral stored-format byte
  specs ([ADR 0003][adr-0003], [ADR 0004][adr-0004], [ADR 0006][adr-0006],
  [ADR 0009][adr-0009]), avoiding lock-in to a single application runtime.
- **Technical substance over press-release hyperbole:** As reflected in the
  [Hacker News discussion](./discussion.md), technical evaluators rapidly tune
  out marketing superlatives ("groundbreaking", "zero costs forever") when
  basic architecture, NAT traversal, and threat models are missing. Leading
  with clear ADRs, explicit threat-model boundaries ([ADR 0012][adr-0012]), and
  reproducible benchmarks builds far stronger developer trust.

[article-source]: https://pears.com/blog/holepunch-unveils-groundbreaking-open-source-peer-to-peer-app-development-platform-pear-runtime
[hn-thread]: https://news.ycombinator.com/item?id=39373960
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
