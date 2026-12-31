# Automerge Repo Hacker News feedback summary

Summary of the Hacker News discussion on the
[Automerge Repo announcement][article-source] (see
[article summary](./article.md); [HN item 38193640][hn-thread], posted
November 8, 2023; 219 points and 43 fetched comments across 16 top-level
threads, with active participation from Automerge/Ink & Switch lead Peter van
Hardenberg, posting as `pvh`, and CRDT benchmark co-author Heather Miller,
posting as `heathermiller`).

## Context

`automerge-repo` wraps `Automerge-Core` with pluggable storage and network
adapters plus React and Svelte bindings to lower the barrier to building
local-first JavaScript applications. Because Automerge is one of the longest-run
local-first research projects (backed by Ink & Switch alongside Martin
Kleppmann, Orion Henry, and Alex Good), the thread drew practical questions
from application developers evaluating local-first toolkits, Rust/Flutter
users, and researchers comparing CRDT trade-offs.

## Positive reception and what people want

- **High-level, opinionated integration defaults.** Long-time followers welcomed
  packaging Ink & Switch's in-house storage and networking patterns into an
  approachable API so developers no longer have to invent wire framing or
  IndexedDB persistence from scratch.
- **Reliable offline-first and multi-device sync, including single-user apps.**
  Commenters valued Automerge specifically for handling network partitions and
  disconnected editing — from a multiplayer game's networking and save files
  (`neftaly`) to single-user multi-device note apps (`GeneralMaximus`) backed
  by an always-on sync server and local discovery transports (mDNS, Bluetooth).
- **Clear guidance on data modeling, delta sync, and multi-transport fallback.**
  Developers asked concrete architectural questions about sizing documents
  ("unit of collaboration" vs. individual linkable entities), delta-based wire
  synchronization across distant versions, simultaneous cloud-relay and
  peer-to-peer transports, and storage adapters for S3 or Postgres.
- **Turnkey authorization and end-to-end story.** Commenters asked for simple
  declarative access control (such as Firebase-style rules evaluated against
  document membership) rather than leaving security entirely to external layers.
- **First-class Rust and cross-platform ergonomics.** Developers already running
  `automerge-repo-rs` and `autosurgeon` (for example in Flutter + Rust FFI +
  Axum stacks) wanted the same ergonomic polish and partial hydration/reconcile
  workflows enjoyed by JavaScript/React users.
- **Fine-grained UI reactivity and collaborative undo/redo.** Early adopters
  asked for slice-level state subscriptions to avoid full-app re-renders on
  large apps, as well as reliable undo/redo semantics (an ongoing research area
  highlighted as a historical blocker).
- **Long-term sustainability transparency and hosted apps.** Evaluators asked
  who funds Automerge and whether it will still exist in two years (`pvh`
  reassured readers with its six-year track record and non-VC sponsored
  open-source model), while at least one reader wished for a commercial hosted
  product (such as a collaborative Markdown/Quarto editor).

## Critiques, concerns, and skepticism

- **Performance gap under high-concurrency editing and benchmark defensiveness.**
  The sharpest exchange in the thread centered on benchmarks showing Yjs
  outperforming Automerge under simultaneous multi-user typing
  ([arXiv:2212.02618][crdt-paper]). When `pvh` described heavy simultaneous
  typing benchmarks as somewhat artificial compared to serial/asynchronous
  editing observed in Ink & Switch's *Upwelling* research, `heathermiller`,
  `titzer`, and `Terretta` pushed back strongly: town halls, classrooms, and
  pair/group co-editing are real concurrent workloads, and limit studies are
  essential engineering tools for uncovering scalability pathologies. `pvh`
  apologized and acknowledged that Automerge's engineering priorities had
  focused more on asynchronous/partitioned merging than peak live concurrency.
- **Friction between real-time CRDTs and traditional file/VCS workflows.** One
  commenter (`benatkin`) argued that calling collections "repos" borrows VCS
  goodwill while behaving differently from explicit commit-and-push workflows,
  and noted that many users wanting local-first software prefer traditional
  open/edit/save files rather than always-on real-time collaboration before a
  collaborator even exists.
- **Unresolved authorization, undo/redo, and documentation rough edges.**
  Readers flagged broken tutorial links from earlier blog posts (merged into
  the quickstart), the absence of standard S3/Postgres backend examples,
  unfinished authorization models, and the continuing difficulty of defining
  multi-user undo/redo cleanly.
- **Comparison uncertainty across the local-first landscape.** Developers
  evaluating sync stacks asked how `automerge-repo` compares with Yjs,
  Replicache, WatermelonDB, and ElectricSQL, underscoring confusion over which
  architecture fits which workload.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Automerge vs. Yjs performance and concurrency benchmarks | ~10 comments (`#38195613`) | Heated debate between `heathermiller`, `pvh`, `titzer`, and `Terretta` over whether multi-writer stress tests are realistic or artificial. Clarified a genuine workload split: Yjs excels at live concurrent sessions, whereas Automerge has emphasized partitioned/asynchronous merging and offline resilience. |
| Data modeling, multi-transport sync, backends, and auth | ~4 comments (`#38195680`) | `pcl` and `pvh` worked through document granularity ("data that travels together"), simultaneous transports (MessageChannel + WebSocket, future mDNS vs. relay priority), delta sync on the wire, KV range-query storage adapters, and open authorization work. |
| Rust and Flutter ecosystem ergonomics | ~4 comments (`#38196528`) | `satvikpendem` and `izak30` shared real production usage of `automerge-repo-rs`, `autosurgeon`, and `automerge_orm`, noting that Rust hydration/reconciliation lags behind the ergonomics of the JavaScript/React toolkit. |
| Governance, funding, and research lab vs. product company | ~7 comments (`#38197600`, `#38196523`, `#38198779`) | `pvh` explained Automerge's six-year Ink & Switch lineage, non-VC sponsored open-source funding, and production hardening under Alex Good; commenters valued Martin Kleppmann's involvement and debated research library vs. paid end-user app. |
| Mental models: files, VCS commits, single-user offline, and undo | ~9 comments (`#38200122`, `#38201831`, `#38201962`, `#38202390`) | Tension between implicit CRDT history and explicit open/edit/commit file workflows; confirmation that single-user multi-device offline sync still benefits from an always-on sync server; discussion of `Automerge.diff` inverse patches and why collaborative undo remains an open problem. |

## Implications for Collective

This discussion sharpens several lessons for Collective's positioning and
engineering discipline ([project goals][readme]):

- **Validate Collective's explicit commit/edition model over implicit CRDTs.**
  Commenters distinguished between live multi-cursor co-editing (where CRDTs
  like Yjs shine) and explicit file/edition workflows with offline staging and
  verifiable snapshots. Collective's immutable Merkle DAG editions
  ([ADR 0002][adr-0002]) and explicit commit history with signed mutable heads
  ([ADR 0013][adr-0013]) align directly with the traditional local-first file
  and archival workflows that CRDT-centric toolkits leave awkwardly served.
- **Treat stress benchmarks as first-class truth, not distractions.** The
  sharp pushback on dismissing concurrent benchmarks reinforces Collective's
  commitment to adversarial, reproducible simulation and locked scorecard
  evaluation ([ADR 0005][adr-0005], [ADR 0008][adr-0008]). Claiming real-world
  fitness requires measuring hard regimes honestly and publishing clear scope
  boundaries.
- **Design authorization and encryption into the core formats early.**
  `automerge-repo` deferred access control and end-to-end encryption, leaving
  adopters asking how to secure shared data. Collective's capability-based
  `ObjectRef` encryption and anonymous access envelopes ([ADR 0010][adr-0010])
  coupled with blind storage objects ([ADR 0003][adr-0003]) ensure security is
  not bolted on afterward.
- **Acknowledge the role of always-on anchors and multi-transport priority.**
  Even single-user offline sync needs an always-on peer when devices are not
  simultaneously online, and multi-transport stacks eventually need explicit
  local-vs-relay prioritization. Collective's transport-independent seam
  ([ADR 0006][adr-0006]) and community anchor-host framing
  ([ADR 0001][adr-0001], [ADR 0011][adr-0011]) match what practical users
  expect.
- **Keep documentation links live and language boundaries crisp.** Dead
  tutorial links and diverging Rust vs. JS ergonomics eroded developer
  confidence even on a well-respected project. Governing Collective's stored
  formats with standalone byte specs and test vectors ([ADR 0004][adr-0004],
  [ADR 0009][adr-0009]) helps keep cross-language implementations coherent.

[article-source]: https://automerge.org/blog/automerge-repo/
[hn-thread]: https://news.ycombinator.com/item?id=38193640
[crdt-paper]: https://arxiv.org/abs/2212.02618
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
