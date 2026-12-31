# Jazz – Apps with Distributed State

- **Source URL:** [https://jazz.tools/][jazz-home]
- **HN discussion:** [HN item 41748912][hn-thread] ([summary][discussion])
- **Article date:** Snapshot reflects Jazz 2 beta (post-October 2024 rewrite)
- **HN discussion date:** October 5, 2024
- **Author / Organization:** Anselm Eickhoff and Garden Computing ([garden.co][garden])
- **Status note:** The live [jazz.tools][jazz-home] landing page now presents
  **Jazz 2** (beta, repository [garden-co/jazz2][jazz2-repo]), a substantial
  architectural pivot from the October 2024 **Classic Jazz** (`0.x`) release
  discussed on Hacker News (now archived at [classic.jazz.tools][jazz-classic]).
  This summary covers the archived Jazz 2 page and flags where it diverges from
  the Classic Jazz model examined in the [HN discussion][discussion].

## Overview

Jazz positions itself as *"the data layer that you own"*: an embedded relational
database and real-time sync engine imported directly into an application's
backend rather than operated as a standalone database service. Instead of
wiring together separate systems for an ORM, API endpoints, blob storage,
durable streams, real-time messaging, and client-side state caches, Jazz
exposes tables, large binary or text values, collaborative rich text, and
declarative access policies through one schema and query surface.

Clients can start thin — querying live data over the app's own origin without
shipping a full local engine — and opt into local-first execution when offline
use and instant optimistic writes matter. That design differs markedly from
Classic Jazz (`0.x`), which modeled state as end-to-end encrypted CRDTs
(`CoValue` maps/lists and public-key `Group` permissions) synced through a
managed "Jazz Mesh" service. Jazz 2 shifts the center of gravity to a
developer-owned backend running on serverless or self-hosted infrastructure
with server-evaluated declarative policies.

## Technical architecture and key claims

- **Backend-embedded, BYOC deployment:** Jazz is imported as a library into a
  Next.js, Hono, Express, Node, Bun, or Effect backend and persists data on the
  host platform's native storage — Vercel (Persistent Drive / SQLite / Vercel
  Blob), Cloudflare Durable Objects, AWS EC2 (EBS), or a plain server using
  SQLite and local files. The project claims zero separate database server to
  operate and serverless scale-to-zero on supported platforms.
- **Code-first schema and compiled declarative permissions:** Developers define
  tables and permission policies in TypeScript (`schema.ts`), referencing
  authenticated user claims returned by any existing auth provider (such as
  Better Auth or WorkOS). A code generator (`npx jazz-tools generate`) compiles
  the definitions into `jazz.app.json`, `jazz.permissions.json`, and typed
  bindings. Jazz claims to optimize each query jointly with its applicable
  policies so identical authorization rules hold across server route handlers
  and direct browser live queries.
- **Unified column model backed by prolly trees:** Blobs (up to multi-gigabyte
  files with range reads), append-only durable streams, large JSON documents
  (streamable via JSON pointers), long Markdown strings, and collaborative rich
  text are all represented as ordinary relational columns governed by the same
  permission policies. Internally, large values are stored as prolly trees so
  appends, point edits, partial sync, and streaming queries transfer only the
  needed subtrees.
- **Progressive thin-to-local-first client engine:** Frontend bindings (React,
  Vue, Svelte, Solid, Effect, plain TypeScript, and React Native) subscribe to
  reactive queries over a `/jazz` route on the app's own origin. Thin web
  clients minimize bundle size and reflect writes after one round trip; local-
  first clients (always on for React Native, opt-in or lazy-loaded on web) run
  the same Rust engine on-device for offline reads and immediate optimistic
  writes. Experimental Rust, Swift, Kotlin, and Go clients are also listed.
- **Dual consistency transactions:** Jazz 2 separates two transaction classes:
  - *Mergeable transactions* for eventually consistent, local-first writes
    reconciled by merge strategies.
  - *Serializable transactions* with ACID serializable isolation (optimistic on
    the client, validated and potentially rejected by the server) for global
    invariants such as unique names, inventory counts, or account balances.
- **Branching, edit history, and live schema migrations:** Jazz provides
  branch-like views over rows (supporting drafts through git-like workflows
  with per-branch permissions), automatic audit metadata (`$createdBy`,
  `$createdAt`, `$updatedBy`, `$updatedAt`), and edit history. Schema changes
  generate live compatibility-layer migrations (`migrations/*.ts`) that
  translate between versions so older clients continue operating without
  stop-the-world rollouts.
- **Open-core BYOC pricing tiers:** Single-instance deployments are MIT-licensed
  and free; Jazz Pro (source-available) allows free sharding up to 4 GB total
  RAM in one region; Jazz Scale ($200/month for 1,000 Peak Active Sessions plus
  $50 per additional 1,000) unlocks unlimited sharding and multi-region
  operation. A built-in cost calculator estimates hosting a 1,000-MAU daily
  collaborative workload at roughly $5/month on Cloudflare Durable Objects,
  $0/month on Vercel Sandbox (with hibernation), $25.20/month on Hetzner, and
  $61.30/month on AWS EC2.

## Scope, limitations, and stated trade-offs

- **Beta status and breaking generational shift:** Jazz 2 is explicitly labeled
  a beta release whose API is incompatible with Classic Jazz (`0.x`), while the
  Cloudflare Worker backend and Rust, Swift, Kotlin, and Go clients remain
  experimental.
- **Sharding and multi-region behind non-MIT tiers:** Although the single-node
  core is MIT-licensed, horizontal sharding and multi-region replication require
  the source-available Pro tier (capped at 4 GB RAM) or a paid Scale/Custom
  license.
- **Backend-trusted authorization model:** Unlike Classic Jazz's end-to-end
  encrypted blind-sync design, Jazz 2 evaluates declarative policies inside the
  developer's backend against server-verified auth sessions and relies on
  server arbitration for serializable ACID transactions.
- **Client and platform trade-offs:** Thin clients cannot render optimistic
  writes without manual local UI state, serializable transactions require UI
  error paths for server rejections, and serverless hibernation introduces cold-
  wake latency (estimated at ~0.75 s p50 / ~4 s p95 on Vercel Sandbox, where
  the core region is fixed permanently once created).

## Relevance to Collective

- **Shared data-structure intuition, different trust boundary:** Jazz 2's use of
  prolly trees to support partial sync and range reads over large values mirrors
  Collective's motivation for content-addressed Merkle DAGs ([ADR 0002][adr-2])
  and canonical paged shard manifests ([ADR 0014][adr-14]). However, Jazz 2
  terminates authorization and schema logic inside a trusted backend, whereas
  Collective enforces a blind-host, schema-agnostic boundary where storage
  peers see only bare CIDs and visible links ([ADR 0003][adr-3],
  [ADR 0010][adr-10], [ADR 0012][adr-12]).
- **Lessons from the Classic-to-Jazz-2 pivot:** Jazz's move from pure client-
  side E2EE CRDTs (`CoValue` / `Group`) toward relational queries, explicit
  migrations, and server-checked ACID invariants highlights where developers
  hit friction in pure peer-to-peer state systems. Collective deliberately
  avoids promising general-purpose ACID transactions or live relational queries
  at the storage layer, focusing instead on immutable versioned collections and
  local-first offline verification ([ADR 0001][adr-1], [ADR 0013][adr-13]).
- **Schema evolution and offline compatibility:** Jazz 2 treats live schema
  migrations as a first-class problem for heterogeneous clients. Collective
  addresses long-lived format compatibility at the storage layer through
  self-describing CIDs and composable payload codecs ([ADR 0009][adr-9]) backed
  by language-neutral byte specifications ([ADR 0004][adr-4]), while leaving
  application-level schema transforms above the blind host boundary.
- **Same Rust engine across environments:** Jazz 2's strategy of running one
  Rust core across server and local-first devices reinforces Collective's choice
  of a single deterministic Rust host implementation tested across simulated
  and real deployments ([ADR 0004][adr-4], [ADR 0005][adr-5]).

[jazz-home]: https://jazz.tools/
[jazz-classic]: https://classic.jazz.tools
[jazz2-repo]: https://github.com/garden-co/jazz2
[garden]: https://garden.co
[hn-thread]: https://news.ycombinator.com/item?id=41748912
[discussion]: ./discussion.md
[adr-1]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-2]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-3]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-5]: ../../adrs/0005-deterministic-simulated-network.md
[adr-9]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-10]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-12]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-13]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-14]: ../../adrs/0014-shards-as-unit-of-replication.md
