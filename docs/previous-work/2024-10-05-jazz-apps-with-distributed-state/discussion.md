# Jazz Hacker News feedback summary

Summary of the Hacker News discussion on [Jazz – Apps with Distributed
State][jazz-home] ([article summary][article]; [HN item 41748912][hn-thread],
posted October 5, 2024; 500 points and 174 fetched comments across 42 top-level
threads, with extensive live responses from founder Anselm Eickhoff, posting as
`theanzelm`, alongside local-first peers Aaron Boodman as `aboodman` and Jess
Martin as `jessmartin`).

## Context

When this thread ran in October 2024, Jazz was in its original "Classic Jazz"
(`0.x`) generation: a TypeScript local-first framework built around end-to-end
encrypted JSON-like CRDTs ("Collaborative Values" / `CoValue`), public-key
`Group` permissions, and a managed "Jazz Mesh" cloud sync and persistence
service (`npx jazz-run sync` for self-hosting). Since then, [jazz.tools][jazz-home]
has evolved into Jazz 2 (a backend-embedded relational engine; see
[article summary][article]).

Because Classic Jazz targeted encrypted, offline-capable, peer-syncable shared
state with cryptographic permissions and optional self-hosted sync peers, the
discussion surfaced exact questions Collective also faces around key
revocation, schema evolution, pricing/lock-in, and sync topology.

## What people want

- **Local-first primitives that hide backend plumbing.** Experienced local-first
  builders (`jessmartin`, `aboodman`, `timolins`, `Doorknob8479`) praised Jazz
  for pushing distributed state, offline caching, and real-time sync below the
  app layer so developers can build collaborative software without hand-rolling
  a custom backend.
- **Pragmatic hybrid sync: P2P protocol with always-on persistence.** Commenters
  (`aboodman`, `Humphrey`) welcomed `theanzelm`'s clear distinction between a
  decentralized source-of-truth/P2P protocol and using an always-on sync server
  ("S3 for collaborative data") so devices do not need to be online
  simultaneously.
- **Clean self-hosting and escape hatches from vendor lock-in.** Recalling the
  shutdown of Google Realtime API (`avodonosov`) and startup mortality
  (`chr15m`), readers valued the MIT license and one-command self-hosted sync
  server (`npx jazz-run sync`) as essential protection against SaaS lock-in.
- **Predictable storage-based pricing and regional data residency.** Indie
  developers (`earthnail`, `pshc`) preferred paying for storage rather than
  connected "sync-minutes," and European developers (`yohannparis`) explicitly
  asked for EU-only hosting (London/Prague) and clear metadata residency
  guarantees.
- **Framework-agnostic, cross-platform, and native support.** Beyond React,
  commenters asked for vanilla JS (`cyanydeez`, `veidelis`), Vue and Svelte
  (`oever`, `Doorknob8479`), React Native for offline mobile apps (`timolins`),
  Rust (`Doorknob8479`), Python (`Ey7NFZ3P0nzAe`), Go (`didip`), and Flutter
  (`MrGreenTea`).
- **Concrete answers on partial sync, GDPR erasure, and transport
  independence.** Developers (`dalben`, `azeirah`) wanted granular subset sync
  for large histories, field-level permission composition, hard erasure beyond
  tombstones for GDPR compliance, and transport-agnostic sync capable of
  running over local links like Bluetooth or Wi-Fi Direct.
- **Proof from real applications and vendor-neutral benchmarks.** Commenters
  (`graypegg`, `beorno`) wanted evidence that the framework was extracted from
  real shipping apps (not toy demos) and asked for vendor-neutral comparisons
  against Automerge, Yjs, Loro, PowerSync, RxDB, SignalDB, and InstantDB.

## What people do not want

- **Unresolved schema evolution in long-lived offline apps.** Critics (`olvn`,
  `klabb3`) viewed "migrations: coming soon" as a major red flag, citing Ink &
  Switch's [Cambria][cambria] research and arguing that additive-only protobuf
  rules and "hoping to provide guardrails" do not inspire confidence when
  thousands of offline clients hold divergent schemas.
- **Unverified cryptographic and revocation claims.** Security-minded readers
  rejected *"it's all open source"* as a substitute for an impartial third-party
  audit (`boffinAudio`), flagged missing KDF hygiene on ECDH outputs before
  XSalsa20-Poly1305 (`d-z-m`), asked how malicious or oversized writes are
  stopped without server-side validation (`somishere`), and challenged how
  CRDT-based group encryption handles concurrent admin revocations across a
  network partition (`mcrakhman`).
- **Metered connection-time pricing that punishes active apps.** `earthnail`
  calculated that Jazz Mesh Pro's per-device sync-minute pricing ($79 for
  30,000 sync-minutes) would cost $1,500/month in sync minutes for a small
  storage-heavy indie app, calling connection-time billing misaligned with how
  users pay for software.
- **Fragile launch demos and broken browser basics.** Several commenters
  (`frenchie4111`, `rozap`, `rbattula`, `exac`, `janderland`, `huhtenberg`) hit
  a homepage iframe bug that hijacked browser back-button history, a Private
  Mode IndexedDB crash in Firefox, and a live chat demo outage triggered with
  only 3–4 users (though `theanzelm` won goodwill by debugging and fixing them
  in-thread).
- **"Coming soon" gaps on core production workflows.** Skeptics (`softfalcon`,
  `bbor`, `janpmz`) worried about missing backend interop, two-way database
  sync, cursors, and escape hatches when an app outgrows framework abstractions,
  plus doubts about 10,000-user fan-out performance in unoptimized TypeScript.
- **Reinventing a worse database on the client.** A recurring sub-debate
  (`jimmywetnips`, `enugu`, `softfalcon`, `bhl`) warned that custom JS state
  stores end up reimplementing SQLite poorly (citing the inner-platform effect),
  though `whizzter` countered that CRDT sync semantics should stay explicit
  rather than hidden under SQL abstractions.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Live demo outage & back-button hijack | ~38 comments (`#41770494`, `#41770610`, `#41775076`) | Chat demo broke under 3–4 users (initially suspected 340 KB spam message), homepage iframe trapped browser back history on Firefox/Safari, and Firefox Private Mode failed on IndexedDB writes. Founder's fast, candid fixes earned respect even from critics. |
| "Coming soon" gaps, scale, & frontend DBs | ~28 comments (`#41770794`) | Whether Jazz is production-ready without cursors/DB interop; 10k-user N×N fan-out complexity; and whether frontend state frameworks inevitably reinvent SQLite (`sqlsync.dev`) vs needing explicit CRDT data models (`whizzter`). |
| Comparisons & ecosystem positioning | ~25 comments (`#41770929`, `#41771858`, `#41774148`, `#41776687`, `#41776713`, `#41779249`) | `aboodman` and `theanzelm` distinguished Jazz (decentralized document-sync CRDTs with optional centralized persistence peer) from InstantDB, Firebase, Meteor, PartyKit, Convex, GunDB, DXOS, and Iroh; calls for vendor-neutral comparisons. |
| Cryptographic permissions, audits, & revocation | ~19 comments (`#41774929`, `#41772429`, `#41776596`, `#41785637`, `#41786639`) | Demand for third-party audits beyond open source; hiding member lists in support chats; write validation/DoS defense without a trusted server; concurrent admin revocations under partition (`mcrakhman`); and KDF hygiene on ECDH keys (`d-z-m`). |
| Schema evolution & migrations | ~12 comments (`#41778831`, `#41779065`) | Tension between append-only GraphQL/protobuf schema discipline and real-world migrations across offline clients (`Cambria`), including how old clients merge unknown fields and whether signed sandboxed transforms could help. |
| Self-hosting, pricing, EU residency, & lock-in | ~16 comments (`#41770858`, `#41770698`, `#41774367`) | Pushback against per-minute sync billing ($1,500/mo indie estimate); appreciation for `npx jazz-run sync` self-hosting and MIT license; European users requesting EU-only datacenter isolation and metadata clarity. |
| Language/framework breadth & real-world proof | ~20 comments (`#41771096`, `#41771507`, `#41774404`, `#41775803`, `#41775977`) | Requests for vanilla JS, Svelte, Vue, React Native, Rust, Python, Go, and Flutter; questions on subset sync, per-field permissions, and GDPR hard deletion; confirmation that Jazz drives real apps (`learn-anything.xyz`, `invoiceradar.com`). |

## Implications for Collective

Collective is a local-first, content-addressed storage system for durable,
shared datasets ([project goals][readme]) rather than an application state
framework, yet this thread highlights hard engineering problems shared across
encrypted local-first systems:

- **Aligns well with Collective's design decisions (not yet all implemented):**
  - *Honest hybrid availability model:* Commenters strongly validated pairing a
    peer-to-peer protocol with always-on persistence peers so devices do not
    have to be online together — matching Collective's mix of intermittent user
    devices and always-on community anchor hosts ([ADR 0001][adr-1],
    [ADR 0012][adr-12]).
  - *Capability-based read control with explicit forward revocation:*
    `mcrakhman`'s concurrent-revocation puzzle and `ccorcos`'s concern about
    exposing full member lists validate Collective's choice of anonymous access
    envelopes, capability `ObjectRef` sub-graphs, and explicit forward
    revocation on future editions rather than pretending CRDT group keys solve
    partitioned consensus ([ADR 0010][adr-10], [ADR 0013][adr-13]).
  - *Granular sync and schema-agnostic storage:* `dalben`'s questions about
    syncing subsets without pulling whole histories and `olvn`'s warnings on
    schema evolution align with Collective's paged Merkle DAG shards
    ([ADR 0002][adr-2], [ADR 0014][adr-14]), self-describing CIDs and payload
    codecs ([ADR 0009][adr-9]), and keeping application schemas out of blind
    hosts ([ADR 0003][adr-3]).
  - *Transport independence and non-lock-in specs:* Demand for syncing over
    arbitrary transports and avoiding vendor lock-in reinforces Collective's
    narrow transport seam ([ADR 0006][adr-6]) and standalone stored-format
    specs ([ADR 0004][adr-4]).
- **Risks and priorities this feedback reinforces:**
  - *Document revocation and abuse boundaries explicitly.* Clearly explain what
    happens under concurrent admin actions, how oversized or abusive objects
    are bounded by local storage budgets and shard verification
    ([ADR 0001][adr-1], [ADR 0012][adr-12], [ADR 0014][adr-14]), and plan for
    independent cryptographic review before making production privacy claims.
  - *Clarify deletion and retention semantics early.* Users immediately ask
    whether deletion is soft (tombstones) or hard erasure (GDPR). Make garbage
    collection, pinning, and retention boundaries legible in Day-2 workflows
    ([ADR 0011][adr-11], [ADR 0013][adr-13]).
  - *Treat demos and first-run resilience as trust tests.* A single bad payload
    or read-only storage mode (like Firefox Private Mode) can sour first
    impressions. Exercising adversarial payloads and degraded local storage
    inside deterministic simulation ([ADR 0005][adr-5], [ADR 0008][adr-8])
    prevents avoidable launch failures.

[jazz-home]: https://jazz.tools/
[article]: ./article.md
[hn-thread]: https://news.ycombinator.com/item?id=41748912
[cambria]: https://www.inkandswitch.com/cambria/
[readme]: ../../../README.md
[adr-1]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-2]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-3]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-5]: ../../adrs/0005-deterministic-simulated-network.md
[adr-6]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-8]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-9]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-10]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-11]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-12]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-13]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-14]: ../../adrs/0014-shards-as-unit-of-replication.md
