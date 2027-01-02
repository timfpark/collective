# GenosDB (GDB) – Decentralized P2P Graph Database

- **Source URL:** [https://www.npmjs.com/package/genosdb][genos-npm]
  (with [GitHub README][genos-gh])
- **HN discussion:** [HN item 44745383][hn-thread] ([summary][discussion])
- **Article date:** Living repository README (Stable Beta)
- **HN discussion date:** July 31, 2025
- **Author / Organization:** Esteban Fuster Pozzi ([estebanrfp][author])
- **Status note:** The archived GitHub README reflects later "Stable Beta"
  features — including a custom `GenosRTC` transport with Cellular Mesh,
  recursive `$edge` traversals, `db.scope`, hybrid ML-KEM-768 + ECDH
  post-quantum encrypted records, `GenosSRV` fallback superpeer, and native
  macOS/Linux peers — that evolved after the July 2025 [HN thread][discussion]
  (where WebRTC sync used Trystero and declarative graph traversal was not yet
  shipped). Core source code is **proprietary / closed source** (free
  production builds only).

## Overview

GenosDB (GDB) is a browser-first, decentralized peer-to-peer graph database
written in vanilla JavaScript and distributed as a zero-dependency minified
npm/CDN bundle. Its thesis is that modern web applications can store structured
graph data locally in the browser's Origin Private File System (OPFS), sign and
verify operations with client-held cryptographic keys, and replicate changes in
real time over WebRTC without operating a central database server.

Influenced by and crediting the GunDB community, GenosDB emphasizes zero-config
browser ergonomics: Nostr relays handle peer discovery out of the box without
ever seeing application payloads, cross-tab state stays synchronized via
`BroadcastChannel`, and an optional Security Manager bundles WebAuthn
biometrics, role-based access control (RBAC), per-node cryptographic ACLs, and
rule-driven role governance.

## Technical architecture and key claims

- **Local OPFS storage with zero external runtime dependencies:** Nodes and
  edges persist locally in the browser's OPFS. Serialization uses an internal,
  dependency-free MessagePack codec (claiming byte-for-byte continuity across
  releases), paired with the browser's native `CompressionStream` (DEFLATE /
  zlib) to shrink disk and wire payloads. The author claims tens of thousands
  of write operations per second without blocking the UI thread.
- **Hybrid P2P sync (`GenosRTC`) and Nostr signaling:** Peers discover one
  another via Nostr relays and exchange data over WebRTC data channels (while
  local browser tabs sync over `BroadcastChannel`). Active peers exchange small
  compressed deltas from a sliding-window oplog, automatically falling back to
  a full-state transfer for long-offline peers.
- **Scaling topologies and partitioned scopes:**
  - *Cellular Mesh (`{ rtc: { cells: true } }`):* Groups large networks (100+
    peers) into interconnected cells with bridge nodes, claiming to reduce
    mesh connection complexity from O(N²) to O(N).
  - *Scoped sync rooms (`db.scope(field, values)`):* Places each replica into
    targeted graph partitions so peers sharing no common scope never connect.
- **Optional superpeer (`GenosSRV`) and native peers:** For deployments needing
  guaranteed availability, a single-file, zero-dependency fallback server
  (`dist/genossrv.min.js`, runnable on Bun or containers) acts as an always-on
  superpeer providing durable catch-up, 24/7 governance signing, and optional
  self-hosted signaling. Companion macOS/Linux native peers provide a CLI, C
  library, and Swift, Kotlin, and Python bindings.
- **LWW + HLC conflict resolution and graph queries:** GenosDB intentionally
  omits a full CRDT engine in favor of per-node Last-Write-Wins (LWW) ordered
  by Hybrid Logical Clocks (HLC). The query engine supports CRUD, reactive
  `db.map` subscriptions, and declarative multi-hop recursive graph traversals
  via an `$edge` operator.
- **Cryptographic Security Manager, ACLs, and post-quantum envelopes:**
  - *RBAC & WebAuthn:* Biometric/hardware key registration via WebAuthn,
    customizable role hierarchies (`superadmin`, `admin`, etc.) with automatic
    expiration stored inside the synchronized graph, and signature verification
    on every peer.
  - *Declarative governance:* Last-match-wins role promotion and demotion
    evaluated from native GenosDB queries and signed by a superadmin (from a
    browser session or `GenosSRV`).
  - *Node-level cryptographic ACLs & post-quantum encryption:* Encrypted
    records (`db.sm.put`) use hybrid ML-KEM-768 + ECDH key envelopes derived
    from a recovery phrase; `grant` issues a per-record envelope and `revoke`
    rotates the key so revoked readers cannot decrypt subsequent writes.
- **Spec-and-vector verification for a closed-source bundle:** Although core
  source code is proprietary, the repository publishes `CRYPTOGRAPHY.md`,
  `SECURITY.md`, browser/Node conformance test vectors (`tests/vectors/`), and
  an MIT-licensed audit toolkit (`genosdb-audit`) for inspecting published npm
  and CDN releases against the specification.

## Scope, limitations, and stated trade-offs

- **Proprietary closed-source core:** Production builds are free for personal
  and commercial use, but the license forbids reading, modifying, decompiling,
  or reverse-engineering the core source code. Even with published specs and
  conformance vectors, closed-source cryptography and storage engines create
  substantial auditability, vendor-continuity, and trust barriers.
- **LWW conflict semantics drop concurrent writes:** Avoiding CRDTs keeps the
  bundle small and fast, but per-node LWW with HLCs overwrites rather than
  merges concurrent updates to the same node.
- **Real-world WebRTC fragility without `GenosSRV`:** The README explicitly
  acknowledges that browser P2P faces external network and NAT uncertainties,
  recommending the optional `GenosSRV` superpeer whenever guaranteed
  availability or offline catch-up is required.
- **Concentrated governance authority and bus factor:** Role governance relies
  on superadmin signing keys (browser or superpeer), and maintenance rests
  primarily on a single author assisted by AI tooling under "Spec Driven
  Development."

## Relevance to Collective

- **Specs and test vectors matter — and open source still matters more:**
  GenosDB's `CRYPTOGRAPHY.md`, conformance vectors, and bundle-verification
  commands illustrate how language-neutral byte specs and test vectors enable
  independent verification. Collective adopts that same spec-and-vector rigor
  while keeping both specs and the Rust implementation open source so users
  never have to trust a proprietary binary ([ADR 0004][adr-4]).
- **Per-record key envelopes vs blind capability DAGs:** GenosDB's per-record
  encrypted envelopes with key rotation on `revoke` closely parallel
  Collective's capability `ObjectRef` encryption, anonymous access envelopes,
  and forward revocation ([ADR 0010][adr-10]). Unlike GenosDB, however,
  Collective keeps role hierarchies and application schemas completely outside
  blind storage hosts ([ADR 0003][adr-3]) and protects mutable collection heads
  with self-certifying signed updates and anti-rollback defense rather than a
  global superadmin RBAC table ([ADR 0013][adr-13]).
- **Immutable Merkle editions vs mutable LWW nodes:** Where GenosDB overwrites
  mutable graph nodes via LWW + HLC, Collective stores immutable content-
  addressed Merkle DAG editions so offline readers can cryptographically verify
  individual pages and inspect full commit history without losing concurrent
  work silently ([ADR 0001][adr-1], [ADR 0002][adr-2], [ADR 0013][adr-13]).
- **Scoped sync and availability anchors:** GenosDB's `db.scope` partitioning
  and optional `GenosSRV` superpeer reinforce Collective's model of shard-
  scoped replication ([ADR 0014][adr-14]) complemented by always-on community
  anchor hosts ([ADR 0012][adr-12]), while highlighting why deterministic
  simulation over realistic links ([ADR 0005][adr-5], [ADR 0008][adr-8]) is
  vital before claiming O(N) mesh scalability.

[genos-npm]: https://www.npmjs.com/package/genosdb
[genos-gh]: https://github.com/estebanrfp/gdb
[author]: https://estebanrfp.com
[hn-thread]: https://news.ycombinator.com/item?id=44745383
[discussion]: ./discussion.md
[adr-1]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-2]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-3]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-5]: ../../adrs/0005-deterministic-simulated-network.md
[adr-8]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-10]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-12]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-13]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-14]: ../../adrs/0014-shards-as-unit-of-replication.md
