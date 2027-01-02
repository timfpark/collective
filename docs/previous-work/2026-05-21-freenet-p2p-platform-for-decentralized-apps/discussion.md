# Show HN: Freenet (May 2026) Hacker News feedback summary

Summary of the Hacker News discussion on
[Show HN: Freenet, a peer-to-peer platform for decentralized apps][hn-thread]
([freenet.org][freenet-home], summarized in [article.md](./article.md); posted
May 21, 2026; 390 points and 261 comments across 36 top-level threads, with
extensive participation from Freenet founder Ian Clarke as `sanity` and legacy
Freenet/Hyphanet maintainers `ArneBab` and `nextgens`).

## Context

This May 2026 Show HN was the major public debut of the live Rust/WebAssembly
Freenet rewrite (formerly Locutus), seven months before the December 2026
Freenet 1.0 release. Technically, commenters engaged deeply with Wasm-defined
CRDT state merging, transport obfuscation, NAT hole-punching, mobile limits,
and reputation bootstrapping. Socially, over half the thread (161 of 261
comments inside a single top-level branch) became a heated dispute over the
2023 Freenet-to-Hyphanet rebrand, nonprofit governance, the removal of
mandatory anonymity, and founder communication style.

## What people want

- **Flexible, application-defined state synchronization.** Distributed-systems
  commenters welcomed Wasm-defined merge and summary/delta sync algorithms,
  noting that no single CRDT or deletion policy (such as tombstones vs.
  bounded message windows) fits all data types and that custom sync can yield
  major storage and bandwidth savings. Several suggested event-log patterns
  (similar to Automerge with hybrid logical clocks) as reusable primitives.
- **Concrete, working apps that make abstract infrastructure tangible.**
  Commenters praised River (real-time group chat) as stronger proof than
  whitepapers alone and encouraged leading demos with concrete developer
  workflows such as decentralized Git hosting (`freenet-git`) and local-first
  tools.
- **Clear answers on illegal-content exposure and host risk.** Prospective
  node operators wanted concrete assurance that contributing disk and
  bandwidth would not expose them to CSAM or legal liability, drawing clear
  distinctions between Tor relays (encrypted forwarding) and exit nodes or
  plaintext/discoverable hosting.
- **Cross-device, low-friction access including mobile and browser.** Users
  asked about mobile-to-desktop server-free sync, Android and iOS support,
  and browser-only ways to try the network (such as a public proxy) before
  installing native binaries.
- **Decentralized identity, naming, and Sybil resistance without single
  gatekeepers.** Commenters scrutinized centralized donation-issued Ghost Keys
  and asked for anonymous offline purchase options (such as physical coupons),
  decentralized Web-of-Trust or zero-knowledge proofs, and clear naming
  schemes analogous to DNS, I2P, or GNUnet.
- **Honest threat-model clarity for censored regions.** Users who had tried
  evading state firewalls (such as China's Great Firewall) asked directly
  whether the UDP transport resists deep packet inspection (DPI) and timing
  analysis, and welcomed honest disclosure alongside pluggable transport hooks.
- **Effective, non-adversarial project stewardship.** Even readers sympathetic
  to the rewrite urged clear governance, financial transparency for a
  501(c)(3) nonprofit, and constructive communication ("being effective" over
  "being right") to sustain community trust.

## What people do not want

- **Reusing an established project's name for an incompatible threat model.**
  Critics and legacy maintainers argued that repurposing the "Freenet" name
  for a platform without built-in anonymity — while spinning off the original
  software as Hyphanet — broke user expectations, confused bookmarks and
  history, and guaranteed recurring controversy.
- **Opaque governance and perceived backroom decisions.** Legacy maintainers
  (`ArneBab`, `nextgens`) and critics (`qcl820DV34`) objected strongly to
  major architectural and branding decisions made without open community
  consensus and raised questions about how prior donations and awards were
  allocated.
- **Culture-war rhetoric and defensive founder engagement.** Once a commenter
  linked 2023 mailing-list posts containing political buzzwords ("woke mind
  virus"), dozens of commenters reported losing confidence in the project's
  stewardship — particularly when the founder doubled down defensively rather
  than de-escalating.
- **Cryptocurrency bolted onto P2P infrastructure.** When a commenter
  suggested minting a cryptocurrency to incentivize resource sharing, others
  pushed back sharply that crypto carries a toxic reputation capable of
  killing serious decentralized-infrastructure projects; Ian Clarke also noted
  Freenet's eventual consistency cannot solve double-spend natively.
- **Pushing hard distributed-systems problems onto app authors without
  primitives.** Skeptics warned that commutative merging alone does not solve
  retroactive-state tampering (such as late votes invalidating closed polls)
  or Sybil flooding without stronger building blocks and resource accounting.
- **Accidental CSAM encounters.** Long-time observers recalled immediately
  encountering CSAM on classic Freenet and viewed any P2P network without
  credible abuse controls as a non-starter.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Rebrand, governance, and nonprofit finances | ~70 comments (`#10`, `#3`, `#35`) | Dispute among `qcl820DV34`, `ArneBab`, `nextgens`, and `sanity` over the 2023 Locutus-to-Freenet rename, Hyphanet spinoff, mailing-list process, and 501(c)(3) funding transparency. |
| Mailing-list politics and founder communication style | ~65 comments (`#10`) | Triggered by archived 2023 mailing-list posts (`kstrauser`), turning into a meta-debate on "being right vs. being effective," culture-war signaling, and whether defensive founder replies alienate prospective contributors. |
| Anonymity removal, censorship resistance, and CSAM | ~35 comments (`#10`, `#18`, `#26`, `#29`, `#33`) | Whether dropping mandatory anonymity betrays Freenet's 1999 mission (`cess11`, `KaiserPro`, `nextgens`, `ArneBab` citing darknet research and dissidents) or enables mainstream usability and legal safety via pluggable anonymity and reputation (`nightpool`, `sanity`). |
| Wasm contracts, CRDTs, and consistency limits | ~21 comments (`#2`, `#4`, `#14`, `#24`) | Deep technical Q&A on CvRDT/CmRDT semantics, idempotence, tombstones, summary/delta sync, event logs vs. Automerge (`mweidner`), timestamp trust in River, and retroactive-write attacks vs. blockchains (`miki123211`). |
| Transport, NAT traversal, mobile, and naming | ~23 comments (`#17`, `#20`, `#25`, `#26`, `#30`) | iOS Wasm restrictions and mobile background bandwidth; browser-only proxy access; encrypted UDP vs. state DPI/timing analysis; gateway-assisted vs. Holepunch/Tailscale NAT hole-punching (`adamfisk`); SSK-style contract hashes vs. DNS; Tor relay vs. exit-node risk. |
| Incentives, Ghost Keys, and Sybil defense | ~14 comments (`#5`, `#7`) | Centralized donation-issued Ghost Keys vs. crypto burn, Web of Trust, karma, and peer-level cost/benefit disconnection; strong anti-cryptocurrency pushback (`thrance`). |
| Ecosystem comparisons and demo strategy | ~13 comments (`#13`, `#15`, `#22`, `#28`) | Comparisons to Napster, Gnutella, BitTorrent, Braid (`toomim`), Internet Computer, and Git-based local-first social tools (`9social` / `freenet-git`); advice to anchor explanations in tangible demos. |

## Implications for Collective

This discussion occurred seven months before the December 2026 Freenet 1.0
thread and foreshadows many of the same technical and trust dynamics relevant
to Collective ([project goals][readme]):

- **Keep host semantics simple, verifiable, and non-executable.** Commenters
  liked flexible sync logic, but noted how easily arbitrary mutable state
  creates hard edge cases (clock manipulation, retroactive writes, abuse
  costing). Collective's choice of immutable content-addressed Merkle DAGs,
  separate signed mutable heads with anti-rollback rules, and blind hosts that
  never execute untrusted application code keeps the storage layer far easier
  to verify and secure ([ADR 0002][adr-0002], [ADR 0003][adr-0003],
  [ADR 0013][adr-0013]).
- **Separate transport modularity from threat-model promises.** Commenters
  valued Ian Clarke's candid admission that custom UDP does not defeat state
  DPI, while still asking for pluggable transports. Collective's narrow
  transport-independent service seam with explicit direct TCP and isolated
  bridged Tor profiles — and plain disclosure of out-of-scope adversaries —
  matches that expectation ([ADR 0006][adr-0006], [ADR 0012][adr-0012]).
- **Avoid token/crypto incentives and rely on shared community stewardship.**
  The sharp backlash against adding a cryptocurrency reinforces Collective's
  non-financial, community-preservation model where members contribute
  explicitly bounded local disk to collections they care about
  ([ADR 0001][adr-0001], [ADR 0011][adr-0011], [ADR 0014][adr-0014]).
- **Lead with concrete workflows and calm, transparent governance.** Practical
  demos (such as browsing, editing, and preserving a real library archive via
  standard filesystem and git-like tools) communicate value far better than
  abstract protocol slogans — and keeping architectural decisions open and
  well-documented in ADRs avoids the trust erosion seen in abrupt governance
  fights.

[hn-thread]: https://news.ycombinator.com/item?id=48223362
[freenet-home]: https://freenet.org/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
