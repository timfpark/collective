# Automerge Repo: A "batteries-included" toolkit for local-first applications

- **Source URL:** [Automerge Repo announcement][article-source] (submitted to
  Hacker News as the dated path [`/blog/2023/11/06/automerge-repo/`][hn-url])
- **HN discussion:** [HN item 38193640][hn-thread] (see
  [discussion summary](./discussion.md))
- **Article date:** November 6, 2023
- **HN discussion date:** November 8, 2023
- **Author / Organization:** Automerge contributors / Ink & Switch
- **Status note:** The November 2023 announcement describes the initial
  JavaScript beta release of `automerge-repo`; later Automerge blog entries
  document subsequent `Automerge Repo 2.0` (May 2025) and `Automerge 3.0`
  (July 2025) releases.

## Overview

The Automerge team at Ink & Switch introduces `automerge-repo`, a higher-level
JavaScript library built on top of `Automerge-Core` to remove the storage and
networking plumbing that previously made adopting Automerge in real
applications difficult.

Local-first software aims to combine real-time multi-user collaboration with
offline-first editing by keeping data on each user's device and synchronizing
in the background. While `Automerge-Core` already solved conflict-free merging
with Conflict-free Replicated Data Types (CRDTs), it intentionally left
storage backends, wire framing, synchronization scheduling, and UI integration
to application developers. `automerge-repo` packages Ink & Switch's internal
application patterns into default adapters and framework bindings so developers
can instantiate a repository, attach storage and network adapters, and focus on
application logic.

## Technical architecture and key claims

- **Repository abstraction (`Repo`):** Applications construct a `Repo` with a
  `RepoConfig` containing an optional `peerId` (defaulting to a random ID), an
  optional `StorageAdapter`, an array of `NetworkAdapter` instances, and an
  optional `SharePolicy` predicate deciding whether a given document should be
  shared with a connected peer. Despite using "peer" terminology, the library
  supports both client-server and peer-to-peer topologies — in fact, the
  project's sync server runs essentially the same `Repo` code with server-side
  storage and network adapters.
- **Document handles and addressing (`DocHandle`):** Creating or looking up a
  document via `repo.create()` or `repo.find(url)` returns a `DocHandle` with a
  unique URL of the form `automerge:<base58 encoded bytes>`. Callers load state
  asynchronously with `doc()` or `whenReady()` followed by synchronous
  `docSync()`, mutate documents through `change()`, and subscribe to local or
  remote updates via `on("change")`.
- **Pluggable storage layer:** `StorageAdapter` targets any binary key-value
  store supporting prefix range queries (such as Redis). Concurrency control is
  handled inside `automerge-repo` rather than required from the storage backend,
  allowing multiple repositories to share storage safely. Out-of-the-box
  adapters cover browser IndexedDB and Node.js filesystems.
- **Pluggable transport layer:** `NetworkAdapter` emits peer-discovery and
  incoming-message events and provides a `send` method, assuming only a
  reliable, in-order per-peer channel (such as TCP, WebSockets, or potentially
  Bluetooth Low Energy). Built-in adapters include client/server WebSockets,
  `MessageChannel`, and `BroadcastChannel`, with community work underway on
  WebRTC. A public experimental sync server (`wss://sync.automerge.org`) is
  provided for prototyping only, with explicit disclaimers against production
  use due to the absence of privacy, reliability, or data-safety guarantees.
- **UI framework integrations:** Official packages bind `Repo` and `DocHandle`
  to React (`@automerge/automerge-repo-react-hooks`, via `RepoContext` and
  `useHandle`) and Svelte (`@automerge/automerge-repo-svelte-store`, via
  `setContextRepo` and `document`). Because Automerge produces immutable
  snapshots with structural sharing on change, React applications retain
  standard reference-equality optimizations (`React.memo`, `useMemo`).
- **Multi-language roadmap:** Although the announced release targets JavaScript
  only, parallel implementations on other platforms are noted, led by
  `automerge-repo-rs` in Rust.

## Scope, limitations, and stated trade-offs

The authors explicitly characterize `automerge-repo` as **beta quality** and
not yet ready for high-traffic production workloads, citing two concrete
performance bottlenecks:

- **Large edit histories:** Collaboratively edited documents exceeding roughly
  60,000 edits can be slow to synchronize.
- **In-memory sync requirement:** The synchronization protocol requires loading
  a document completely into memory while syncing, creating scaling pressure on
  sync servers handling heavy traffic over large documents.

Beyond implementation performance, the post highlights major unsolved problems
across the broader local-first stack that `automerge-repo` does not yet solve
out of the box:

- Authentication and authorization
- End-to-end encryption
- Schema evolution and migrations
- Version control workflows (branching, explicit history management)

## Relevance to Collective

`automerge-repo` illustrates both the value of separating core storage/network
plumbing from application state and the sharp architectural differences between
CRDT-based collaborative document toolkits and Collective's immutable
content-addressed dataset storage ([project goals][readme]):

- **Clean storage and transport seams:** Like Collective's strict separation of
  local storage from a narrow transport seam ([ADR 0006][adr-0006]),
  `automerge-repo` keeps adapters minimal (prefix-range KV storage and reliable
  in-order peer messaging) so both client nodes and always-on sync/anchor hosts
  reuse the same core orchestration code.
- **Mutable CRDT documents vs. immutable Merkle DAG editions:** Automerge
  synchronizes live mutable documents in memory and explicitly notes scaling
  limits on large histories and large in-memory documents. Collective instead
  stores immutable, content-addressed Merkle DAG objects verifiable page by
  page ([ADR 0002][adr-0002]) with explicit commit chaining and signed mutable
  heads ([ADR 0013][adr-0013]), avoiding whole-dataset memory residency during
  replication and supporting large archival collections alongside incremental
  edits.
- **Built-in access control and blind hosting:** The capabilities
  `automerge-repo` flags as missing frontier work — end-to-end encryption,
  authorization, and version-control semantics — are first-class architectural
  concerns in Collective through opaque payload envelopes
  ([ADR 0003][adr-0003]), capability-based `ObjectRef` encryption and
  revocation ([ADR 0010][adr-0010]), and explicit commit/edition history
  ([ADR 0013][adr-0013]).
- **Application-level ergonomics:** Automerge's focus on "batteries-included"
  defaults and immediate developer onboarding reinforces Collective's Day-1
  workflow goals ([ADR 0011][adr-0011]): clean low-level contracts only drive
  adoption when paired with sensible defaults and frictionless quickstarts.

[article-source]: https://automerge.org/blog/automerge-repo/
[hn-url]: https://automerge.org/blog/2023/11/06/automerge-repo/
[hn-thread]: https://news.ycombinator.com/item?id=38193640
[readme]: ../../../README.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
