# Automerge 3.0 Hacker News feedback summary

Summary of the Hacker News discussion on [Automerge 3.0][am-post] ([article
summary][article]; [HN item 44777086][hn-thread], posted August 3, 2025; 353
points and 36 fetched comments across 10 top-level threads, with participation
from Automerge co-creator Martin Kleppmann, posting as `martinkl`, and CRDT
researcher Joseph Gentle, posting as `josephg`).

## Context

Automerge 3.0 announced a rearchitecture of the Rust-backed CRDT engine to
operate directly on its compressed columnar representation in memory, shrinking
RAM usage by more than 10x (for instance, pasting *Moby-Dick* dropped from
700 MB to 1.3 MB) and cutting extreme document load times from over 17 hours to
9 seconds while keeping full Automerge 2 file-format compatibility.

Because Collective deliberately builds on immutable content-addressed Merkle
DAGs rather than fine-grained CRDTs at the storage layer, this discussion is a
useful window into when practitioners actually want CRDTs, when simpler sync
or server-authoritative models fit better, and what questions arise around
benchmarks, permissions, and data modeling.

## Positive reception and what people want

- **Dramatically lower memory and load-time overhead.** Readers (`jjangkke`,
  `mikehotel`, `steve_adams_86`) were impressed by the 700 MB-to-1.3 MB memory
  drop and 17-hour-to-9-second load speedup, noting that lag on large documents
  had previously been a major barrier and that operating directly on compressed
  columnar structures also unlocked practical sync-server density.
- **Honest decision frameworks for choosing a sync engine.** Developers
  evaluating a crowded local-first ecosystem (`jjangkke`, `dotancohen`,
  `naiquevin`, `ChadNauseam`) wanted clear guidance on when to pick Automerge
  versus ElectricSQL, Convex, Zero, LiveStore, or a plain single-user sync
  protocol — and appreciated candid answers (like `netghost`'s split between
  multi-user collaborative documents vs server-authoritative app state, and
  `martinkl` pointing event-sourcing workloads to [LiveStore][livestore]).
- **Explicit conflict visibility with sensible defaults.** `n_u` and
  `erikerikson` unpacked Automerge's hybrid LWW + multi-value register model
  (ordered by Lamport counter + `actorId` tie-breaker, with
  `Automerge.getConflicts` exposing concurrent writes), illustrating developer
  interest in clear mathematical semantics rather than opaque merges.
- **Rust and C APIs beyond browser JavaScript.** Readers (`nextaccountic`,
  `netown`, `mkl`, `michelpp`) welcomed the Rust core and C API wrapper,
  specifically asking whether native bindings could power non-web software
  such as terminal UIs.
- **Real document-versioning workflows.** Technical writer `DiddlyWinks`
  described a concrete everyday pain point — tracking changes to specific
  passages across a shared document repository without manually duplicating
  files in folders — alongside editor integration questions like TipTap over
  ProseMirror (`andrewingram`, `bhl`).
- **Sub-document permissions and richer data structures.** `andrewingram` asked
  about permissioned blocks *within* a single document (read/edit restrictions
  for subsets of users), `alexejb` asked about tree-move CRDT operations, and
  `metaketa` (`parture.org`) wanted strongly typed Rust structs with domain
  validation enforced during CRDT application.

## Critiques, concerns, and skepticism

- **Missing comparative benchmarks and speed-vs-memory trade-offs.** The top
  comment (`cyanydeez`) asked immediately for benchmarks against Yjs, echoed by
  `josephg` (who noted core devs said it was much faster, yet wanted published
  numbers) and `hugodan` (pointing performance seekers to `jsonjoy`).
  `steve_adams_86` also asked whether compressing down to 1.3 MB traded away
  sync or edit throughput relative to uncompressed RAM.
- **CRDTs are overkill for single-user sync and awkward for event sourcing.**
  Multiple commenters cautioned against reaching for CRDTs by default:
  `pcthrowaway` advised `dotancohen` (building a single-user voice-note app
  synced across desktop/mobile over S3) to avoid CRDTs altogether; `naiquevin`
  found Automerge mismatched for single-user one-device-at-a-time webapps; and
  `martinkl` confirmed Automerge does not fit deterministic replay of immutable
  per-device events well.
- **Unanswered gaps in permissions, tree moves, and typed Rust ergonomics.**
  `andrewingram`'s question on permissioned sub-document blocks received no
  answer, `bhl` noted Martin Kleppmann's tree-move prototype still had not
  landed in Automerge, and `metaketa` observed that `Autosurgeon` (typed Rust
  mapping) appeared stale and lacked business-logic validation hooks.
- **Operational sizing and plain-English clarity.** `jjangkke` noted it was
  unclear what hardware a production Automerge sync server requires or how many
  concurrent reads/writes it supports, while `siva7` admitted — despite a high
  upvote-to-comment ratio — still not understanding clearly what Automerge
  actually does for an application.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Benchmarks & memory-vs-speed mechanics | ~10 comments (`#44811141`, `#44815898`) | Calls from `cyanydeez`, `josephg`, and `hugodan` for Yjs / `jsonjoy` benchmarks; `steve_adams_86` and `skirmish` exploring how runtime compressed columnar data cuts RAM 500x+ (drawing parallels to Parquet/DuckDB) and whether sync speed suffered. |
| CRDTs vs ElectricSQL, LiveStore, & single-user sync | ~12 comments (`#44813693`, `#44821370`) | `jjangkke` vs `netghost` on Automerge (collaborative documents) vs ElectricSQL (server-authoritative state); `dotancohen`, `pcthrowaway`, and `naiquevin` concluding single-user cross-device sync rarely needs CRDTs; `ChadNauseam`, `metaketa`, and `martinkl` clarifying why immutable event replay fits `livestore.dev` better than Automerge. |
| CRDT semantics, tree moves, & sub-doc permissions | ~7 comments (`#44811216`, `#44814081`, `#44820463`) | `n_u` and `erikerikson` confirming LWW + multi-value register with Lamport counters + `actorId`; tree moves still unshipped (`alexejb`, `bhl`); TipTap works via schema wrapping (`bhl`); intra-document permissioned blocks unanswered (`andrewingram`). |
| Rust/C bindings, TUIs, & technical writing | ~8 comments (`#44816298`, `#44818326`, `#44819766`, `#44817684`) | Interest in Rust/C bindings for terminal UIs (`netown`) alongside Convex/Zero; technical writers wanting passage-level versioning in one repo (`DiddlyWinks`); `dang` compiling nine prior Automerge HN threads back to 2018. |

## Implications for Collective

Collective is a local-first, content-addressed storage system for preserving
and evolving shared collections ([project goals][readme]) rather than a
collaborative text CRDT, and this discussion validates several core boundaries
in Collective's architecture:

- **Aligns well with Collective's design decisions (not yet all implemented):**
  - *Not forcing CRDTs on every dataset:* Commenters repeatedly observed that
    single-user cross-device sync, immutable event logs, and archival datasets
    should not pay CRDT complexity. Collective's immutable Merkle DAG editions,
    explicit commit chaining, and signed mutable heads ([ADR 0001][adr-1],
    [ADR 0002][adr-2], [ADR 0013][adr-13]) fit single-author, archival, and
    multi-contributor collection workflows cleanly — while blind storage
    objects ([ADR 0003][adr-3]) still allow collaborative apps to layer CRDTs
    above Collective when needed.
  - *Sub-graph read permissions solved at the storage layer:* `andrewingram`'s
    unanswered request for permissioned blocks inside one document maps
    directly to Collective's tagged `ObjectRef` capability links and anonymous
    access envelopes ([ADR 0010][adr-10]), which let different sub-trees carry
    distinct read keys inside one collection.
  - *Format stability across implementation rewrites:* Preserving the exact
    Automerge 2 binary format while rearchitecting memory internals underscores
    why Collective locks down language-neutral stored-format specs and
    self-describing CIDs/codecs up front ([ADR 0004][adr-4],
    [ADR 0009][adr-9]).
  - *Compact runtime representations:* Automerge 3.0's 500x RAM reduction from
    avoiding uncompressed runtime inflation is a direct lesson for keeping
    Collective's host metadata, shard manifests, and simulator state compact
    ([ADR 0005][adr-5], [ADR 0014][adr-14]).
- **Risks and priorities this feedback reinforces:**
  - *Publish reproducible comparative benchmarks and sizing numbers.* Even an
    enthusiastically upvoted release drew immediate demands for head-to-head
    benchmarks and server hardware sizing. Collective's eight-dimension
    scorecard and paired-seed baselines ([ADR 0008][adr-8]) should stay visible
    and concrete in public release notes so evaluators can see throughput, RAM,
    and latency trade-offs directly.
  - *Lead with plain-English "what this is and when to use it."* `siva7`'s
    confusion and the recurring ElectricSQL/LiveStore/single-user comparisons
    show that local-first jargon obscures practical fit. Collective's Day-1
    docs ([ADR 0011][adr-11]) should state plainly which workloads Collective
    excels at (durable libraries, archives, offline-verifiable shared datasets)
    and which belong to other tools (real-time collaborative rich-text CRDTs or
    server-authoritative SQL apps).

[am-post]: https://automerge.org/blog/automerge-3/
[article]: ./article.md
[hn-thread]: https://news.ycombinator.com/item?id=44777086
[livestore]: https://livestore.dev/
[readme]: ../../../README.md
[adr-1]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-2]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-3]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-5]: ../../adrs/0005-deterministic-simulated-network.md
[adr-8]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-9]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-10]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-11]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-13]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-14]: ../../adrs/0014-shards-as-unit-of-replication.md
