# Garage Distributed Object Storage Hacker News feedback summary

Summary of the Hacker News discussion on the
[Garage homepage][article-source] (see [article summary](./article.md);
[HN item 41013004][hn-thread], posted July 20, 2024; 518 points and 141 fetched
comments across 21 top-level threads, with rich production reports from storage
operators including a 2 PB Garage deployment (`makkesk8`), a former Ceph
engineer (`yencabulator`), a Cloudflare R2 S3 implementer (`vlovich123`), a
Peergos developer (`ianopolous`), and a 300 TB SeaweedFS operator (`tempest_`),
plus background on Deuxfleurs's collective model from `rakoo`).

## Context

Garage is an AGPL-licensed, S3-compatible distributed object store built by the
French non-profit hosting collective Deuxfleurs to run across heterogeneous,
second-hand machines over ordinary Internet links using Dynamo, CRDTs, and
Maglev hashing. The Hacker News discussion attracted experienced storage
engineers and homelab operators who debated S3 vs. POSIX filesystems, praised
Garage's real-world performance against MinIO, and articulated an unusually
detailed wish list for a **production-grade, coordination-free,
content-addressed blob store**.

## Positive reception and what people want

- **Proven small-file performance, reliable replication, and low RAM usage.**
  Operators running Garage in real environments reported strong results:
  `makkesk8` described migrating roughly **2 PB** from MinIO to Garage after
  two years of headaches with small files on spinning disks and lagging
  replication, seeing a **20–30x overall performance gain**; `icy` praised its
  reliability on home K3s; and `sunshine-o` highlighted its much lower memory
  footprint compared to MinIO.
- **CRDTs over Raft for operational resilience.** Operators strongly approved
  of choosing CRDT-based cluster state over Raft (`icy`, `iscoelho`), citing
  production pain where Raft clusters fail dramatically and require manual
  intervention, whereas CRDTs favor uptime across flaky links.
- **A clean, production-grade, content-addressed immutable blob store.** In the
  thread's largest technical design conversation (`#41014781`), `j-pb` and
  `rkunnamp` articulated strong demand for a simple, well-maintained local S3
  replacement storing immutable blobs by cryptographic hash (such as BLAKE3)
  with soft deletes — making operations idempotent, trivially cacheable, and
  coordination-free while keeping application metadata external (in Git or a
  database). `amluto` similarly asked at minimum for first-class multi-hash
  verification metadata (SHA-256, BLAKE, tree hash) on stored objects.
- **Drop-in S3 compatibility for existing tooling.** Despite S3's warts,
  experienced engineers (`vlovich123`, `duskwuff`, `Scaevolus`, `crabbone`)
  emphasized why S3 wins: minimizing the API surface to atomic whole-object
  `GET`/`PUT`/`DELETE` avoids distributed POSIX metadata bottlenecks (locks,
  open files, directory renames, `mmap`) and unlocks immediate compatibility
  with existing clients — even Cloudflare R2 saw far more traffic on its S3
  endpoint than its ergonomic native JS API.
- **Support for heterogeneous, modest hardware and collective governance.**
  Commenters appreciated Garage's mission (`koito17`, `rakoo`): horizontal
  collective hosting on consumer-grade, second-hand hardware over residential
  Internet without datacenter ecological costs or MinIO's homogeneous-hardware
  assumptions. Readers also applauded EU / NLnet public-interest funding and
  formal verification work (`halfa` linking Garage's formal proof for its
  optimal layout algorithm).
- **Simpler auth, fine-grained prefix sharing, and cloud backup replication.**
  Users wished for simpler authentication alongside SigV4, automatic backup
  replication of selected buckets to AWS S3 (`sunshine-o`), and ergonomic
  programmatic read/write credentials scoped to arbitrary user-shared prefixes
  without hitting IAM policy size limits (`dtag00`).

## Critiques, concerns, and skepticism

- **AWS SigV4 authentication friction.** A long-time Garage user
  (`computerfan494`) praised the software but called mandatory AWS SigV4
  signing frustrating bloat for LAN/self-hosted apps, wishing for simple
  header/basic auth or anonymous access. Another engineer (`6LLvveMx2koXfwn`)
  noted that server-side SigV4 requires storing persistent secrets in
  plaintext, creating password-storage security trade-offs.
- **Criticism of S3's flat interface vs. filesystems.** One commenter
  (`fijiaarone`) criticized cloning S3 as settling for a verbose, high-latency
  interface lacking directories, search, and rich metadata, sparking a broad
  educational defense of why distributed POSIX filesystems (like CephFS) are
  dramatically harder to scale and keep consistent.
- **Unequal-disk replication limits across zones.** `Daviey` pointed out that
  Garage's zone-mirroring layout can cap usable storage at the smallest zone
  (e.g., a 10 GB disk in one zone limiting mirroring with 1 TB disks in two
  other zones), which `leansensei` confirmed as a deliberate design choice.
- **Enterprise compliance and audit-logging gaps.** Financial/ML evaluators
  (`sandGorgon`) asked how Garage compares to MinIO on compliance features
  (audit logs, approvals, short-lived credentials), triggering a debate over
  whether audit logging belongs in a reverse proxy or inside the storage server
  itself — and whether Garage even targets enterprise workloads (`vineyardmike`
  vs. `iscoelho`).
- **Over-scoped, abandoned, or inscrutable content-addressed peers.** Surveying
  adjacent CAS projects revealed recurring failure modes: **Perkeep** was
  widely seen as fascinating yet impossible to understand or onboard onto,
  suffering from an "all-in" scope trap and fading maintenance; **Iroh** was
  viewed by `j-pb` as already trying to solve too many user-facing problems
  (mutability, documents, tickets) when engineers wanted a focused blob layer;
  **SeaweedFS** scaled impressively (15B objects / 300 TB for `tempest_`) but
  had sparse operations docs, bus-factor-1 risk, and a reported 2x RAM issue
  (`n_ary`); and **Tahoe-LAFS** / **Verm** raised maintenance-health doubts.
- **Skepticism of content-aware chunking under E2EE.** `j-pb` warned that
  content-defined chunking breaks once data is encrypted end-to-end or already
  compressed, while splitting blobs across nodes adds lookup overhead and
  prevents `sendfile` / contiguous-cache optimizations.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Content-addressed, coordination-free blob storage (`#41014781`) | ~33 comments | Largest design thread. `j-pb` requested a simple, production-grade BLAKE3 content-addressed blob store; `yencabulator` gave an acclaimed primer contrasting strong-consensus RADOS/Ceph, LWW Cassandra, and coordination-free CAS (plus his `plop` FUSE+git+S3 project after `bazil` hit "CRDT merge hell"); broad postmortem of Perkeep, Iroh, Peergos, Tahoe-LAFS, LakeFS, and SeaweedFS. |
| Why S3 vs. distributed POSIX filesystems (`#41013262`, `#41013790`) | ~28 comments | `fijiaarone` questioned replicating AWS S3; `klysm`, `acdha`, `crabbone`, `didntcheck`, `nh2`, `Scaevolus`, and `vlovich123` explained why atomic whole-object `GET`/`PUT`/`DELETE` avoids distributed POSIX lock/rename complexity and wins via ecosystem gravity. |
| AWS SigV4 auth, homelab vs. enterprise, and prefix sharing (`#41013294`, `#41031617`) | ~24 comments | `computerfan494` criticized mandatory SigV4 complexity; `6LLvveMx2koXfwn` flagged plaintext server key storage; `vineyardmike` vs. `iscoelho` debated homelab vs. Fortune 500 adoption; `dtag00` asked how to issue fine-grained per-prefix sharing credentials beyond MinIO/AWS IAM limits. |
| Production MinIO migration, motivation, and audit logging (`#41015129`, `#41015149`, `#41014879`) | ~22 comments | `makkesk8` reported a 20–30x speedup moving ~2 PB from MinIO to Garage (small files + replication); `rakoo` explained Deuxfleurs's horizontal collective ethos on second-hand hardware; `withinboredom`, `mdaniel`, and `Too` debated proxy vs. in-app audit logging for regulated workloads. |
| CRDTs vs. Raft, layout proofs, and storage ecosystem (`#41014698`, `#41014622`, `#41019506`, `#41013236`, `#41014343`) | ~18 comments | Praise for CRDTs over Raft (`icy`, `iscoelho`), note on zone-capacity symmetry (`Daviey`), link to Garage's formal layout proof (`halfa`), and ecosystem comparisons with SeaweedFS, OpenStack Swift, Apache Ozone, NVIDIA AIStore, and LocalStack. |

## Implications for Collective

This thread reads like a direct validation checklist for Collective's core
architecture ([project goals][readme]):

- **Collective directly builds the missing content-addressed blob layer — with
  clear scope separation.** Engineers (`#41014781`) explicitly asked for a
  durable, coordination-free, cryptographically verified content-addressed
  store where immutable blobs stay decoupled from higher-level metadata.
  Collective's strict separation between blind, CID-verified storage objects
  ([ADR 0002][adr-0002], [ADR 0003][adr-0003], [ADR 0009][adr-0009]) and
  application entities/commit history ([ADR 0013][adr-0013]) hits that exact
  architectural sweet spot without falling into Perkeep's "all-in" onboarding
  trap.
- **Avoid Perkeep's presentation failure and Iroh's perceived scope sprawl.**
  Even sympathetic sysadmins abandoned Perkeep because they could not tell
  what to do after installing it, while others felt Iroh bundled too many
  abstractions together. Collective's crisp crate boundaries
  ([ADR 0007][adr-0007]) and concrete Day-1/Day-2 user walkthrough
  ([ADR 0011][adr-0011]) should keep both the low-level storage contract and
  end-user workflows immediately legible.
- **Keep capability-based sharing free of central IAM policy limits.**
  `dtag00`'s pain trying to model Dropbox-style per-prefix sharing inside S3/IAM
  policy size limits highlights why Collective uses decentralized `ObjectRef`
  capabilities and anonymous access envelopes ([ADR 0010][adr-0010]) rather
  than centralized server-side policy tables or plaintext SigV4 secrets.
- **Respect E2EE realities for chunking and small-object efficiency.** `j-pb`
  correctly noted that content-defined chunking fails on encrypted or
  compressed blobs, while `makkesk8` underscored how badly naive stores choke
  on small files. Collective's paged Merkle DAG manifests and shard-level
  replication ([ADR 0014][adr-0014]), validated under explicit scorecard
  workloads ([ADR 0008][adr-0008]), must benchmark small-object overhead and
  encrypted-payload behavior early.
- **Honor heterogeneous hardware and non-datacenter links.** Garage's success
  on modest, heterogeneous nodes over WAN links validates Collective's
  user-defined storage budgets ([ADR 0001][adr-0001]) and deterministic
  simulation of realistic direct/Tor link conditions ([ADR 0005][adr-0005],
  [ADR 0006][adr-0006]). Note `Daviey`'s unequal-disk warning: shard placement
  should let small-budget participants contribute proportionally without
  capping larger peers' storage utility.

[article-source]: https://garagehq.deuxfleurs.fr/
[hn-thread]: https://news.ycombinator.com/item?id=41013004
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0007]: ../../adrs/0007-workspace-layout-and-dependency-rules.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
