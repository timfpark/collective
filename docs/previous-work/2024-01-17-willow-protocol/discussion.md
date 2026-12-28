# Willow Protocol Hacker News feedback summary

Summary of the Hacker News discussion on the
[Willow Protocol specification launch][article-source] (see
[article summary](./article.md); [HN item 39026791][hn-thread], posted
January 17, 2024; 429 points and 121 fetched comments across 19 top-level
threads, with extensive technical participation from Iroh developers
Rüdiger Klaehn (`rklaehn`) and `b_fiive` — who co-designed parts of Willow
while implementing it in Rust — as well as former IPFS developer and BitTorrent
maintainer `anacrolix`).

## Context

Willow is a modular peer-to-peer protocol family (Willow data model, Meadowcap
capabilities, Confidential Sync, and Drop Format) created by worm-blossom to
support independent, consent-gated, eventually consistent digital spaces with
true deletion. Because the thread quickly expanded into a deep comparison
between **Willow, Iroh, and IPFS** (notably sub-thread `#39027630`), it offers
unusually concrete field reports from distributed-systems practitioners on why
IPFS struggled at scale and what developers actually want from next-generation
P2P storage protocols.

## Positive reception and what people want

- **A practical, high-performance successor to IPFS.** Commenters expressed
  strong appetite for a modern P2P storage stack that avoids IPFS's real-world
  fragility, slowness, and scaling cliffs. Many praised Iroh's Rust libraries
  (`iroh-net`, `iroh-bytes`, `bao-tree`) for combining QUIC+TLS, Tailscale-style
  DERP holepunching relays, and single-hash **BLAKE3 verified streaming** for
  verified range requests over large blobs.
- **Scoped namespaces instead of global chunk publishing.** Engineers agreed
  that not every dataset needs global DHT discovery. Limiting synchronization
  to peers participating in a specific namespace or document (as in Willow and
  `iroh-sync`) makes scaling dramatically simpler than searching a global
  network for every 256 KB block.
- **Fine-grained sharing, mutability, and bounded storage.** Commenters saw
  clear value in a general-purpose, authenticated, permissioned P2P store
  (compared to Dropbox, Syncthing with sharing, Google's Upspin without a
  central key server, and a successor solving Secure Scuttlebutt's append-only
  bloat). Prefix pruning for real space reclamation and GDPR-style deletion
  resonated for internal or trusted clusters.
- **Embeddable, multi-language libraries.** Developers criticized IPFS's
  monolithic Go daemon for blocking a portable `lib-ipfs` and welcomed Rust
  implementations with cross-language bindings (UniFFI for Python, Go, Swift —
  with requests for a clean C API for C/C++/Lua).
- **Clear documentation and thoughtful design.** Multiple readers praised
  Willow's custom specification site — especially its recursive hover-to-define
  terminology popups and custom illustrations — and appreciated a decentralized
  protocol with "no ICO needed."
- **Visible end-to-end encryption guarantees.** When examining Iroh's demo CLI
  tools (`dumbpipe` and `sendme`), commenters emphasized that E2EE is now a
  non-negotiable baseline and must be stated prominently on user-facing pages.

## Critiques, concerns, and skepticism

- **IPFS's scaling and mutability design flaws (sub-thread `#39027630`).**
  Practitioners detailed why IPFS faltered outside small tests: splitting files
  into 256 KB chunks and advertising every chunk CID globally across a single
  XOR-metric Kademlia DHT over heavyweight TCP/libp2p connections causes
  minutes-long hangs around 200,000 files and collapses at terabyte scale.
  Meanwhile, IPNS was widely criticized as too slow to serve as a usable
  mutability primitive, forcing apps onto ad-hoc gossip layers anyway.
- **Skepticism of "higher-order protocols" that do not interoperate.** A major
  debate erupted over Willow leaving namespace identifiers, hashes, and wire
  encodings as parameters without a standardized handshake or negotiation
  layer. Critics called "higher-order protocol" confusing jargon for a
  "protocol construction kit," warned of X.509-style "compatible without
  interoperating" fragmentation, and argued that cryptographic history favors
  opinionated, complete specifications over open-ended frameworks.
- **Overstated "total erasure" claims and CALM-theorem tension.** Critics
  pushed back on claiming "Total erasure of data," noting that once a peer
  reads data, no protocol can guarantee private copies are destroyed. Even
  sympathetic engineers recommended honest phrasing (such as "GDPR-compliant
  erasure" or prefix pruning on cooperating nodes). Another commenter (`j-pb`)
  invoked the CALM theorem, arguing distributed systems cannot combine
  consistency with non-monotonic deletion ("forgetting is ok, deleting is not").
- **Unclear user story and spec-first friction.** Several readers left the
  homepage unsure whether Willow is an installable Dropbox alternative or a
  developer library, and initial commenters dismissed "pure specs without
  implementations" until Iroh and Earthstar developers pointed to active Rust
  and TypeScript implementations co-evolving with the spec.
- **Minor presentation nitpicks.** Commenters flagged non-RFC 3339 date
  formatting (`17/01/2024`) and questioned how subspaces differ from namespaces
  and why keys carry separators.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Willow vs. Iroh vs. IPFS (`#39027630`) | ~38 comments | Largest sub-thread. Detailed diagnosis of IPFS's chunk-per-CID global DHT publishing cliff, Go daemon portability limits, and slow IPNS mutability; deep dive into Iroh's Rust stack (QUIC+TLS, DERP relays, BLAKE3 verified streaming via `bao-tree`, optional BitTorrent Mainline DHT + `pkarr`), Veilid comparison, and CAS vs. NAS tamper-evidence debate (`ComputerGuru` vs. `nayuki`). |
| "Higher-order protocol" and interoperability (`#39028133`) | ~24 comments | Critics (`wavemode`, `smaudet`, `Joker_vD`, `sillysaurusx`) questioned the value of a parameterized spec with no wire format or negotiation handshake; defenders (`rklaehn`, `cobertos`, `layer8`, `alex-mohr`, `conradev`) likened it to Rust const generics, Noise, or a protocol construction kit for shared libraries. |
| "Total erasure of data" and deletion limits (`#39029141`, `#39040219`) | ~15 comments | Tension between reclaiming space / stopping further replication via prefix pruning (`rklaehn`, `wharvle`, `black_puppydog`) and preventing overpromising to users that shared data can be un-read (`ynniv`, `aidenn0`), alongside `j-pb`'s CALM-theorem critique of non-monotonic deletion. |
| Spec vs. implementations and Iroh vs. iRODS (`#39027351`) | ~11 comments | Skepticism of spec-only launches answered by Iroh (`rklaehn`, `b_fiive`) explaining collaborative spec pruning during Rust implementation and range-based set reconciliation ([arXiv:2212.13567][rbsr-paper]); brief contrast of Iroh (end-user P2P SDK) vs. iRODS (datacenter data management service). |
| Concrete use cases, system analogies, and docs UX (`#39028642`, `#39029687`, `#39034282`, `#39029294`) | ~18 comments | Requests for clear "as a user" explanations; comparisons to Dropbox, Syncthing, Upspin (without central key server), Secure Scuttlebutt, Holepunch, and libp2p; strong praise for hover-to-define glossary popups and illustrations. |

## Implications for Collective

The Willow/Iroh/IPFS discussion directly validates several foundational choices
in Collective ([project goals][readme]) while highlighting clear traps to
avoid:

- **Never publish every chunk to a global DHT.** The postmortem on IPFS
  (`#39027630`) is a stark warning: advertising individual 256 KB blocks into a
  global DHT collapses at moderate collection sizes. Collective's decision to
  use **shards as the unit of replication** ([ADR 0014][adr-0014]) over scoped
  collections and communities ([ADR 0012][adr-0012]) keeps discovery and
  replication traffic proportional to collections rather than individual leaf
  objects.
- **Keep cryptographic content addressing alongside explicit mutability.** The
  `ComputerGuru` vs. `nayuki` exchange reinforces why Collective pairs
  immutable, content-addressed Merkle DAGs ([ADR 0002][adr-0002]) — preserving
  tamper-evident links and trustless peer verification — with a separate layer
  for signed mutable collection heads and anti-rollback edition chaining
  ([ADR 0013][adr-0013]), avoiding both pure-CAS rigidity and IPNS-style global
  DHT bottlenecks.
- **Ship opinionated, concrete wire and storage specs — not an abstract
  meta-protocol.** The pushback on Willow's "higher-order" parameterization
  validates Collective's choice to specify exact self-describing CIDs,
  three-stage payload codecs, and byte-level test vectors
  ([ADR 0004][adr-0004], [ADR 0009][adr-0009]) so implementations interoperate
  without manual parameter alignment.
- **Be relentlessly honest about deletion and revocation semantics.** Mirroring
  the "total erasure" pushback, Collective should frame local garbage
  collection, forward revocation ([ADR 0010][adr-0010]), and threat-model
  boundaries ([ADR 0012][adr-0012]) plainly: cooperating nodes stop storing
  and replicating data and revoked readers lose access to future editions,
  while already-downloaded bytes cannot be magically erased from hostile
  devices.
- **Lead with concrete user workflows and real code.** Readers immediately
  asked what installing or using the system looks like in practice and looked
  for prominent E2EE statements. Collective's Day-1/Day-2 walkthrough
  ([ADR 0011][adr-0011]) and runnable deterministic simulation
  ([ADR 0005][adr-0005]) keep specifications grounded in concrete user actions
  and working Rust code.

[article-source]: https://willowprotocol.org/
[hn-thread]: https://news.ycombinator.com/item?id=39026791
[rbsr-paper]: https://arxiv.org/abs/2212.13567
[readme]: ../../../README.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
