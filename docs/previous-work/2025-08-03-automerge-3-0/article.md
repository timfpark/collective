# Automerge 3.0

- **Source URL:** [https://automerge.org/blog/automerge-3/][am-post]
- **HN discussion:** [HN item 44777086][hn-thread] ([summary][discussion])
- **Article date:** July 2025
- **HN discussion date:** August 3, 2025
- **Author / Organization:** Automerge contributors ([automerge.org][am-home])
- **Status note:** HTTP 200; release announcement for Automerge 3.0, shipped as
  the default engine in `@automerge/automerge-repo` and `@automerge/react`
  v2.1.0.

## Overview

Automerge 3.0 is a major release of the local-first Conflict-free Replicated
Data Type (CRDT) sync engine focused on solving one of the longest-standing
operational bottlenecks of full-history CRDTs: runtime memory consumption.
Because Automerge records every fine-grained edit (down to unique IDs per
keystroke) so disconnected peers can merge concurrently, inspect conflicts, and
review version history, earlier versions could consume gigabytes of RAM when
opening documents with deep edit histories.

Automerge 3.0 rearchitects the engine to operate directly on its compressed
columnar representation in memory rather than expanding history into an
uncompressed runtime structure. The release claims an over 10x reduction in
memory footprint — and far more on text-heavy workloads — alongside dramatic
load-time speedups, while preserving full binary file-format compatibility with
Automerge 2 and finalizing its default collaborative-string API.

## Technical architecture and key claims

- **Local-first full-history CRDT sync engine:** Developers mutate plain
  JavaScript objects while Automerge (backed by a Rust core) handles
  persistence and synchronization across offline devices, multiple independent
  sync servers, or direct peer-to-peer links. Retaining complete edit history
  powers conflict detection and version-control workflows.
- **Compressed columnar representation at runtime:** Automerge 2 already stored
  and transmitted change metadata in a compact columnar binary format, keeping
  at-rest overhead modest, but unpacked that history into an uncompressed
  in-memory representation whenever a document was loaded for editing.
  Automerge 3.0 keeps documents in the compressed columnar representation at
  runtime, eliminating that expansion penalty.
- **Headline performance claims:**
  - *Memory reduction:* Over 10x lower memory usage in general; pasting
    *Moby-Dick* into a document drops from **700 MB** in Automerge 2 to
    **1.3 MB** in Automerge 3.
  - *Load latency:* Large-history documents load dramatically faster — citing a
    real document that failed to finish loading after **17 hours** in Automerge
    2 and loaded in **9 seconds** in Automerge 3.
  - *Sync-server density:* Lower per-document RAM makes it practical for busy
    sync servers to hold many large documents resident in memory at once.
- **Zero-migration file format continuity:** Automerge 3.0 uses the exact same
  binary file format as Automerge 2 and maintains a nearly backwards-compatible
  API so existing deployments can upgrade cleanly by bumping the dependency.
- **Simplified string API:** Automerge distinguishes *collaborative strings*
  (character-level concurrent merging) from *non-collaborative strings*
  (atomic values). Automerge 3.0 removes the legacy `Text` class from 1.0,
  promotes Automerge 2's experimental `next` behavior to the default (native JS
  `string` values are collaborative text), and renames `RawString` to
  `ImmutableString`.

## Scope, limitations, and stated trade-offs

- **Full edit history still accumulates metadata:** Operating on compressed
  columnar data slashes the constant factor in RAM and load time, but retaining
  every historical keystroke remains an inherent structural trade-off of
  Automerge's versioned CRDT model.
- **No comparative throughput benchmarks in the announcement:** The post
  reports compelling memory and load-time examples (*Moby-Dick* and the 17-hour
  document) but does not publish head-to-head edit-latency or sync-throughput
  benchmarks against Automerge 2, Yjs, or json-joy — a gap readers immediately
  flagged in the [HN discussion][discussion].
- **Mutable-document focus, not event sourcing or access control:** Automerge
  models mutable collaborative documents rather than deterministic replay of
  immutable domain events, does not yet ship tree-move CRDT operations, and
  provides no built-in per-block/sub-document read/write permissioning.
- **JS-centric developer experience:** Although the core is written in Rust
  with a C API wrapper, JavaScript/TypeScript remains the primary ergonomic
  target (`@automerge/automerge-repo`, `@automerge/react`).

## Relevance to Collective

- **Runtime efficiency from wire/storage formats:** Automerge 3.0's core
  lesson — keeping data in compact, storage-aligned structures at runtime
  rather than inflating objects into bloated in-memory graphs — directly
  informs Collective's Rust host implementation and bounded-memory simulation
  of thousands of hosts ([ADR 0004][adr-4], [ADR 0005][adr-5],
  [ADR 0008][adr-8]).
- **Format continuity across major engine rewrites:** Keeping the Automerge 2
  binary format unchanged across a ground-up runtime rewrite reinforces
  Collective's discipline of governing stored bytes with standalone,
  language-neutral specs and self-describing CIDs/codecs so engines can evolve
  without stranding archived datasets ([ADR 0004][adr-4], [ADR 0009][adr-9]).
- **Storage-layer Merkle DAGs vs application-layer CRDTs:** Collective
  intentionally does **not** bake fine-grained per-keystroke CRDTs into its
  storage layer. Instead, Collective stores immutable content-addressed Merkle
  DAG editions with structural sharing, commit chaining, and signed mutable
  heads ([ADR 0001][adr-1], [ADR 0002][adr-2], [ADR 0013][adr-13]). Because
  Collective hosts are blind and schema-agnostic ([ADR 0003][adr-3]), an
  application that genuinely needs collaborative rich text could store
  Automerge chunks inside Collective objects, while libraries, media archives,
  and single-author datasets pay zero CRDT metadata overhead.
- **Sub-document permissions:** Readers asking how to permission individual
  blocks inside a shared document highlight an area where Collective's
  capability-based `ObjectRef` encryption and access envelopes provide a clean
  storage-layer primitive ([ADR 0010][adr-10]).

[am-post]: https://automerge.org/blog/automerge-3/
[am-home]: https://automerge.org/
[hn-thread]: https://news.ycombinator.com/item?id=44777086
[discussion]: ./discussion.md
[adr-1]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-2]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-3]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-5]: ../../adrs/0005-deterministic-simulated-network.md
[adr-8]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-9]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-10]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-13]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
