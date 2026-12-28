---
title: Threat model and privacy goals
description: Who Collective protects, from whom, what observers may learn across four privacy surfaces, and how abuse resistance coexists with privacy.
author: Collective contributors
ms.date: 2026-12-27
ms.topic: reference
keywords:
  - adr
  - threat-model
  - privacy
  - security
  - tor
  - anti-censorship
  - abuse-resistance
estimated_reading_time: 30
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Protect Collective communities against realistic peer-to-peer, storage-host,
revoked-member, active censoring-network, and host/content-scanner adversaries
— while stating plainly what is out of scope — through a **hybrid two-posture
security model** (with orthogonal content encryption modes), **layered
transport, storage, and identity isolation**, and **local, evidence-based
abuse defense**:

1. **Define explicit adversary boundaries so users are never misled.**
   Collective defends against seven in-scope adversary classes: **colluding
   passive peers** (baseline `10%`), **active hostile peers** (baseline `20%`,
   spanning droppers, **tarpits** that trickle bytes to pin connection slots,
   flooders, corrupt-byte peers, false-claim hosts, **Sybil clusters** where
   one attacker creates many cheap fake identities, and peers selectively
   suppressing one dataset), **untrusted storage hosts**, **revoked former
   members**
   ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   **malicious or faulty publishers and editors**, **single-edge local or
   national network observers and active censors** (capable of IP/port
   blocking, deep packet inspection (**DPI**) and protocol fingerprinting,
   blocking public Tor entry guards and known bootstrap peers, and targeted
   dataset blocking — defended via **Tor bridges**, **pluggable transports**,
   and censorship-resistant bootstrap), and **host and content scanners**
   (disk/storage-volume scanners inspecting plaintext, recognizable framing,
   known CIDs/ciphertext hashes, or local pin lists, plus active network
   known-CID probers — defended via per-host `LocalStore` encryption at rest /
   on-disk blinding, capability-encrypted public datasets, Tor-only serving,
   and Private Community admission gating). Collective explicitly marks
   **global passive adversaries (GPAs)** (state-level internet-wide traffic
   correlation), **compromised live endpoint devices** (live malware,
   rootkits, keyloggers, and RAM extraction on unlocked machines — distinct
   from offline/storage-volume scans), **retroactive revocation**, **physical
   coercion**, and **complete internet blackouts / physical link severance**
   (or total exhaustion of every reachable bridge and pluggable transport) as
   **out of scope**.
2. **Use a hybrid two-posture network model with orthogonal content
   encryption modes.**
   - **Public Commons** (open join without manual invitations) supports
     **both** public dataset modes while preserving bare-`Cid` host interfaces
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)):
     - **Plaintext public datasets** (`encryption = none`, `ObjectRef::Public`
       per [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):
       retained for zero-key-overhead public-domain archives where simple
       cross-writer deduplication matters and host scanning is not a concern.
     - **Capability-encrypted public datasets** (`encryption != none`,
       `ObjectRef::Keyed` capability DAG per
       [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):
       openly readable via a downloadable **public capability bundle**
       (`*.collective-bundle`, imported via `collective join <bundle-file>` or
       stdin/file descriptor — amending
       [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) to keep
       raw `ObjectKey` bytes out of CLI `argv` and enforce `net=tor` before any
       network activity) without requiring Private Community invitations, yet
       stored completely blind so volunteer hosts never hold or serve
       inspectable plaintext — paired with per-host `LocalStore` at-rest
       blinding and Tor-only mode for locally censored public archives.
     Public Commons resists Sybils through local resource caps, reciprocal
     service priority, randomized **proof-of-storage challenges** (checks
     proving a peer has recent access to intact bytes of a claimed shard),
     and replica-independence controls rather than global ban lists.
   - **Private Communities** (for example, sensitive manuscript collections or
     censored collections needing active-probe resistance) confine discovery,
     shard announcements, and peer membership to an **invitation-only peer
     pool** admitted by a collection-scoped **network admission credential**.
     Admission credentials stay strictly separate from
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     read decryption keys (`ObjectKey`), so a community can invite trusted
     blind storage helpers into a private pool without granting read access
     and block uninvited network content scanners entirely.
3. **Protect all four privacy surfaces plus local storage against scanners
   with explicit, non-contradictory rules.**
   - **Readers:** Local-first reads emit zero network traffic
     ([ADR 0001](./0001-decentralized-local-first-storage.md)). Direct mode
     protects content confidentiality (when encrypted) and wire privacy (with
     Step 3 transport encryption), not reader IP anonymity or ISP censorship
     resistance. Tor-only mode (with first-class Arti Tor bridges and
     pluggable transports where public Tor relays are blocked) hides reader
     IPs, keeps requested CIDs confidential against straightforward ISP
     CID-based and holder-IP filtering, and isolates outbound circuits and
     ephemeral client identities per
     `(collection_scope, destination_peer, rotation_window)` so reads reuse
     circuits within a session without reusing circuits, credentials, or
     inbound serving identities across unrelated collections or rotated
     sessions (retaining request-pattern, timing/volume traffic
     classification, selective disruption, bridge availability, and
     small-anonymity-set correlation as bounded residual risks).
   - **Holders and pinners:** Never tie all collections to one global
     persistent `PeerId`. Dual-transport hosts serving **Tor-only Public
     Commons holdings** (such as censored capability-encrypted public
     archives) must give those holdings a cryptographically unlinkable
     Tor-only serving identity and `.onion` endpoint completely separate from
     any directly advertised IP identity (never mixing direct-advertised and
     Tor-only public holdings on one identity, eliminating direct
     cross-transport identifier overlap while retaining probabilistic
     uptime/announcement-burst/timing correlation as an explicit residual risk
     measured in Stage 3). Private collections likewise
     use distinct, cryptographically unlinkable per-collection host pseudonyms
     (`CollectionPeerId`) and (over Tor) dedicated `.onion` endpoints,
     announcing shards and inviting blind storage helpers strictly inside the
     collection's scoped pool. Hosts never announce whether a retained shard
     is a user-pinned local preference or donated preservation space. To
     defeat disk/storage-volume content scanners, **every durable account
     store, including public-only stores, must use per-host encryption at
     rest and on-disk blinding** under a host-local key distinct from
     content `ObjectKey`s. Protect objects, CID indexes, envelopes and local
     pin metadata so zero plaintext, Collective framing or raw known-CID/hash
     matches appear in the store. If protection is unavailable, fail closed.
   - **Publishers and editors:** Keep content-edition signing keys strictly
     separate from network host identities. In Tor-only mode, publish new
     editions (`R2`, `E2`) over fresh isolated outbound circuits using a
     short **stem/relay handoff** (handing new objects to one or two random
     peers before wider gossip) with randomized jitter to blunt **first-seer**
     origin attribution (identifying an author simply because they announced
     an object first).
   - **Structural and access metadata:** Explicitly accept that raw-object
     holders on the wire or in memory see sorted visible `links`, exact
     ciphertext sizes, `payload_codec` headers, and upper-bound
     access-envelope slot counts
     ([ADR 0003](./0003-storage-objects-and-application-entities.md),
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     while keeping on-disk volumes blinded via host-local `LocalStore`
     at-rest encryption and supporting opt-in writer-side mitigations (uniform
     chunking, bucketed padding, `compression = none`, decoy envelope slots,
     and eager re-encryption) for high-sensitivity collections with zero host
     changes.
4. **Keep transport promises crisp, make anti-censorship first-class, and
   forbid cross-transport identity bridging.** Direct mode maximizes opening
   speed and simplicity while exposing peer IPs to contacted peers and
   destination IPs (and IP/port/DPI blocking surfaces) to local ISPs.
   Tor-only mode registers no direct TCP dialer in `TransportRouter`
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)), making
   accidental clearnet leaks structurally impossible, and includes first-class
   Arti **Tor bridges**, **pluggable transports**, and **censorship-resistant
   bootstrap** (no single central bootstrap chokepoint) so users can resist
   general Collective/Tor blocking and straightforward single-dataset ISP
   CID-based or holder-IP filtering (while retaining timing/volume traffic
   classification, selective disruption, and bridge availability as residual
   risks). Dual-transport hosts must **never** advertise a direct IP endpoint
   and **any** Tor-only `.onion` endpoint — whether for Tor-only Public
   Commons holdings or for a Private Community — under the same host identity.
5. **Resolve anonymity versus abuse resistance locally and govern Stage 3
   with paired simulation plus independent real-machine and security review.**
   Penalize provable protocol violations (`IntegrityMismatch`,
   `MalformedResponse`, failed proof-of-storage challenges, rate-limit floods)
   strictly and locally, while treating ambiguous transport failures
   (`Unreachable`, `TimedOut`, `Overloaded`) with soft, fast-decaying backoff
   so honest lossy-mobile, NAT-restricted, and Tor (including bridged-Tor)
   cohorts are never isolated. Partition serving capacity so established
   contributors earn priority while a bounded best-effort pool serves
   anonymous readers and newcomers, and enforce finite per-stream lifetime
   bounds (`max_stream_duration`, or a finite `max_total_bytes` cap paired
   with a minimum-progress floor) alongside open and idle deadlines so
   trickling or never-completing tarpits cannot pin slots indefinitely. Feed
   concrete 20% active-attacker mixes (including blocked-bootstrap and
   targeted-dataset-suppression scenarios), capability-encrypted public
   workloads, deterministic 100%-emission protocol-hygiene audits (including
   zero public-capability `ObjectKey` wire leakage), and sampled 10%
   passive-observer attribution estimators into Stage 3 of
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md), paired with
   mandatory independent human security reviews and real-machine on-disk
   `LocalStore` scanner and live bridged-Tor anti-censorship audits.

**Scope and exceptions.** This governs threat assumptions, anti-censorship and
host-scanner boundaries, privacy rules, transport and local-storage security
promises, cohort-safe abuse-defense requirements, and Stage 3 scorecard
adversary/observer inputs across Collective's storage, filesystem, versioning,
networking, and simulation subsystems. No runtime implementation is added by
this record. Concrete bootstrap and invitation protocols, Arti bridge and
pluggable-transport configuration schemas, host-local `LocalStore` at-rest
encryption/blinding formats, cryptographic node-identity key formats, direct
transport encryption (TLS) handshakes, discovery/routing algorithms, fairness
ledgers, proof-of-storage constructions, and signed collection heads are
separate Step 2 and Step 3 decisions that must satisfy the rules set here.

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amended 2026-12-27 by [ADR 0025](./0025-local-store-protection.md)

*ADR 0025 supersedes the earlier conditional recommendation for durable
account stores. Protection is mandatory, including during recovery and
backup. It does not cover ordinary source files or change the disposable
in-memory preview.*

*(Amendment note:
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) originally
defined three shareable artifacts — key-free `collective://public/...` links
(defaulting to `direct`), zero-secret `collective://envelope/...` links, and
passphrase-protected `*.collective-grant` files — while forbidding raw key
material in CLI `argv` or unmarked stdout and requiring structural `net=tor`
enforcement. To onboard openly readable **capability-encrypted public
datasets** without violating those safeguards, this record amends ADR 0011 to
add a fourth file-based artifact — an open **public capability bundle**
(`*.collective-bundle`, imported via `collective join <bundle-file>` or
stdin/file descriptor, never raw `ObjectKey` bytes in `argv` or
`collective://public/...`) — carrying the root `ObjectRef::Keyed`, a mandatory
`net=tor` lock enforced before any network activity (`direct_tcp_dials == 0`),
`.onion` peer hints, and optional Arti Tor bridge/pluggable-transport hints.
Plaintext public links, private envelope links, and passphrase-protected
`*.collective-grant` files remain unchanged.)*

## Problem and constraints

Collective enables ordinary communities — such as branch libraries sharing a
50 TB [library collection](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline)
across public-domain books and restricted local manuscripts — to preserve
and evolve datasets without a central coordinator
([ADR 0001](./0001-decentralized-local-first-storage.md)). Earlier records
settled core data, transport, and onboarding building blocks:

- [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) and
  [ADR 0003](./0003-storage-objects-and-application-entities.md) expose
  visible child `links` (**content identifiers (CIDs)**) and exact object
  sizes inside content-addressed **Merkle directed acyclic graphs (DAGs)** so
  untrusted hosts can verify, shard, and repair editions without decryption
  keys.
- [ADR 0005](./0005-deterministic-simulated-network.md) and
  [ADR 0006](./0006-transport-independent-service-interfaces.md) support
  public direct links, **network address translation (NAT)**-restricted
  outbound-only hosts, and embedded **Tor** (via **Arti**, the Tor Project's
  pure-Rust Tor library), alongside simulated hostile peers and passive
  observers.
- [ADR 0008](./0008-scorecard-for-evaluating-changes.md) deferred Stage 3's
  concrete attack mixes and privacy scope to this record.
- [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
  provides capability-linked encryption, recipient-anonymous access
  envelopes, and forward revocation while leaving envelope slot counts and
  subgroup topology visible.
- [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) defines
  single-artifact CLI onboarding, keeping `collective://public/...` links
  key-free (defaulting to `direct`), rejecting raw key material in CLI `argv`,
  and enforcing structural `net=tor` locks before dialing.

Without a settled threat model, five architectural tensions pull downstream
protocols in contradictory directions:

1. **Long-lived identity linkability:** If a host advertises every shard it
   holds under one persistent signed identity, any single passive peer maps
   which node hosts every public and private shard across the network — even
   when every packet travels over Tor.
2. **Anonymity versus abuse resistance:** If anyone can mint free anonymous
   identities behind hidden addresses, **Sybil clusters** (one attacker
   creating many cheap fake identities to flood routing tables or dominate
   replica placement), request floods, and false shard-holding claims become
   cheap. Yet banning anonymous peers aggressively — or punishing slow or
   dropped connections harshly — risks cutting off honest minority cohorts
   (lossy mobile, NAT-restricted, and Tor-only branches) and breaching
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s
   `worst_cohort_read_success_delta` and `honest_peer_isolation_rate` floors.
3. **Circuit correlation versus interactive speed:** Tor **onion services**
   (endpoints accepting inbound connections at `.onion` addresses without
   exposing an IP address or open router port) and 6-hop circuits pay 30–60 s
   initial bootstrap and ~200–500 ms **round-trip time (RTT)**. Rebuilding a
   fresh circuit for every object destroys interactive opening speed, whereas
   reusing one circuit indefinitely across unrelated collections lets
   colluding peers stitch a reader's entire reading history together.
4. **Active censorship versus open accessibility:** Censoring ISPs and
   national firewalls may try either to block Collective in general (blocking
   ports, default bootstrap endpoints, or public Tor guards via DPI) or to
   suppress one specific dataset (blocking known holders or disrupting
   discovery for a targeted root CID).
5. **Openly readable censored archives versus host content scanning:** A
   community may publish an archive meant to be openly readable by anyone
   (for example, LGBTQ+ educational resources in a censoring jurisdiction),
   yet volunteer hosts storing those shards face disk/hosting-provider
   content scanners looking for plaintext, recognizable Collective framing,
   or blacklisted content-addressed CIDs/hashes, as well as active network
   probers testing whether a host serves a known CID.

This record resolves those tensions before concrete networking, identity,
local-storage, fairness, and proof-of-storage protocols are designed.

## Adversary catalog: in-scope versus out-of-scope

### In-scope adversaries

Collective's protocols, storage boundaries, and Stage 3 evaluations defend
explicitly against seven adversary classes:

| Adversary class | Assumed capability & scale | Primary objectives | Core Collective defenses |
| --- | --- | --- | --- |
| **1. Colluding passive peers** | Control a configurable fraction of participating hosts (baseline `f_obs = 10%`; Holdout stress `20%`). Log everything arriving at their own `PeerTransport` and discovery boundaries (caller handles, requested CIDs, timestamps, circuit reuse, announcements, and raw objects they hold). Cannot inspect traffic between two honest peers or honest `LocalStore`s. | Trace which branch reads which titles; map which branches hold or pin sensitive collections; identify who published `R2`/`E2`; link a host across collections. | Local-first offline reads; Tor-only transport with collection-and-window-scoped circuit isolation; unlinked read fetches; per-collection pseudonyms and invitation-scoped private discovery; Tor stem/relay publish handoff. |
| **2. Active hostile peers** | Control a configurable fraction of peers (baseline `f_adv = 20%`). Run **droppers**, **tarpits** (stalling, trickling tiny chunks inside idle deadlines, or sustaining a minimum rate without completing to pin slots), **flooders**, **Byzantine corrupt-byte peers**, **false-claim hosts** (claiming to hold shards they discarded without access or proxying challenges to a shared copy), **Sybil clusters** (creating many fake identities, including mature colluding identities sharing one storage copy), and **targeted dataset suppressors** (selectively blackholing discovery or lookups for one blacklisted CID). | Cause permanent data loss; suppress a targeted dataset; stall or fail honest reads; saturate home uplinks; exhaust disk budgets; smuggle corrupt bytes; trigger false bans isolating honest lossy/NAT/Tor peers. | Mandatory raw-byte CID verification (`corrupt_accepted_count == 0`); strict local rate/byte/concurrency/storage caps; `open_timeout`, `idle_chunk_timeout`, and finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` + `min_bytes_per_window`); randomized proof-of-storage challenges, maturation, and replica-independence controls; multi-path discovery and out-of-band peer hints; fault separation protecting flaky honest cohorts. |
| **3. Untrusted storage hosts** | Hold raw shards of encrypted collections — both Private Communities and capability-encrypted public datasets — (encrypted objects, visible `links`, `payload_codec` headers, and any unencrypted `AccessEnvelope` objects `E1`, `E2`) with zero `ObjectKey` or reader private keys. May retain bytes indefinitely and collude with passive peers. | Read encrypted plaintext; tamper with bytes or links undetected; learn reader identities from `E1`/`E2`; falsely claim durable retention while dropping shards. | Bare-`Cid` host boundary ([ADR 0003](./0003-storage-objects-and-application-entities.md)); key-committing **authenticated encryption with associated data (AEAD)** binding envelope + links + codec ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)); recipient-anonymous slots ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)); proof-of-storage checks and replica-independence rules. |
| **4. Revoked former members** | Previously held valid read access to `R1` (including `K_R1`, `K_B1`, `K_Q`, `K_A`, and epoch-1 secrets); may keep historical plaintexts/keys, continue operating a storage host receiving raw bytes of `R2`/`E2`, and mount low-entropy guess attacks (`"1890"` -> `"1891"`). | Decrypt post-revocation edits (`P2`, `B2`, `R2`), new manuscripts (`M`), or updated rosters; confirm guessed edits against ciphertexts. | Forward revocation omitting revoked keys from `E2`; fresh random per-object keys on all new/edited paths (or epoch-rotated convergence secrets); optional eager re-encryption of unchanged sensitive subtrees ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)). |
| **5. Malicious or faulty publishers & editors** | Hold valid write/delegation capability (or publish unauthenticated objects) and emit malformed envelopes, omitted/extra visible `links`, decompression bombs, confidentiality downgrades (`ObjectRef::Keyed` -> `encryption = none`), or equivocating multi-key ciphertexts. | Cause silent data loss on hosts; exhaust reader memory; trick readers into accepting plaintext as encrypted; make one cited CID decrypt to two editions for two readers. | Normative size/link/decompression caps ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)); hard rejection of confidentiality downgrades (`downgrade_accepted_count == 0`); key-committing AEAD; reader link-mismatch reporting ([ADR 0003](./0003-storage-objects-and-application-entities.md)); writer fault attribution (no false peer penalties). |
| **6. Single-edge local or national network observer & active censor** | Passively monitors and **actively interferes with** traffic crossing one participant's local ISP, campus network, or national firewall. Capable of IP/port blocking, **deep packet inspection (DPI)** and TLS/protocol fingerprinting, blocking public Tor entry guards and well-known bootstrap peers, and **targeted dataset blocking** (attempting selective ISP filtering or holder-IP blocking for one blacklisted dataset). Does not monitor both ends of the internet simultaneously and cannot break Tor or **Transport Layer Security (TLS)**. | Learn contacted peers or collections; block Collective in general; block default Tor or bootstrap chokepoints; selectively suppress one dataset without cutting off general traffic. | Tor-only mode with first-class **Tor bridges** and **pluggable transports** (via Arti in `collective-tor`) resisting IP/port, DPI, and public-guard blocking; **censorship-resistant bootstrap** (no single central chokepoint; out-of-band/peer-seeded bootstrap hints); encrypted Tor circuits keeping requested CIDs confidential and resisting straightforward CID-based and holder-IP ISP filtering (retaining timing/volume traffic classification, selective disruption, and bridge availability as residual risks); Step 3 direct TLS hiding wire payloads on uncensored direct links. |
| **7. Host and content scanners** | Two distinct scanner roles targeting locally illegal or censored material: **(a) Disk / hosting-provider / OS storage-volume scanners** inspecting Collective's stored files on disk for plaintext keywords/media, recognizable Collective framing (`envelope_version`, `links`, `payload_codec`, `AccessEnvelope`), **known CIDs or raw ciphertext hashes** of blacklisted datasets (identical across hosts under ADRs 0002/0003), or local pin lists; and **(b) Active network content scanners** crawling Public Commons or probing hosts with known blacklisted CIDs to detect who serves censored material. Does not include live kernel/memory extraction on an unlocked machine (see Out-of-scope #2). | Identify volunteers storing or serving censored material by scanning storage volumes or probing public peers with blacklisted CIDs. | **Per-host `LocalStore` encryption at rest and on-disk blinding** (host-local storage key distinct from content `ObjectKey`s) eliminating plaintext, recognizable framing, known-CID/hash matches, and cleartext pin lists on disk; **capability-encrypted public datasets** keeping plaintext off blind hosts; Tor-only `.onion` serving hiding host IPs from network probers; never advertising pin-vs-donated status (supporting plausible deniability / blind preservation); **Private Community** admission gating blocking uninvited network probes completely. |

#### Anti-censorship scope: general blocking versus targeted dataset suppression

Adversary 6 spans two distinct censorship objectives that require coordinated
network, bootstrap, and dataset-mode defenses:

- **Blocking Collective in general:** An active ISP or national firewall may
  block standard TCP ports, fingerprint direct peer handshakes via DPI, block
  known public bootstrap IPs/domains, and block published Tor directory
  authorities and public entry guards. Collective treats **Tor bridges**
  (unlisted Tor relays) and **pluggable transports** (traffic-obfuscation
  transports such as obfs4 or Snowflake supported by Arti in `collective-tor`)
  as **first-class, in-scope architectural requirements**, paired with
  **censorship-resistant bootstrap** (never relying on one central bootstrap
  chokepoint; supporting peer-seeded, multi-seed, and out-of-band importable
  bootstrap hints and bridge lines).
- **Blocking a specific dataset (targeted dataset suppression):** A censor may
  try to suppress one blacklisted dataset (for example, an LGBTQ+ archive or
  banned historical record) without blocking the whole internet. In Tor-only
  mode (bridged or unbridged), all CID requests and object transfers travel
  inside encrypted Tor circuits, guaranteeing **confidentiality of requested
  CIDs** and **resistance to straightforward CID-based and holder-IP ISP
  filtering**. However, an in-scope single-edge observer still sees encrypted
  flow timing, packet sizes, and transfer volumes, and may discover or block
  individual bridges; therefore **traffic classification / website
  fingerprinting, timing- or volume-based selective disruption, and bridge
  availability remain explicit residual risks** evaluated via independent
  real-machine testing rather than eliminated by Tor encryption alone.
  Combining Tor-only mode with **capability-encrypted public datasets**
  prevents plaintext inspection on blind hosts and hides holder IPs from
  targeted enumeration (provided dual-transport hosts isolate Tor-only public
  holdings under an unlinkable serving identity and `.onion` endpoint); when
  a censor also runs active hostile peers to blackhole discovery of a
  targeted CID, multi-path Sybil-resistant discovery, local-first offline
  retention, and out-of-band peer hints sustain availability. If a community
  must also prevent an active censor from probing whether specific endpoints
  hold a blacklisted CID at all, it must publish the dataset inside an
  invitation-gated **Private Community** peer pool **before publication**
  (migrating an already-public archive requires authoring a newly encrypted
  DAG with fresh keys and fresh CIDs distributed strictly inside the private
  pool; see Deployment 3).

#### Host/content scanner boundary versus compromised live endpoints

Adversary 7 separates **storage-volume and network-probe scanning** (in scope)
from **full live endpoint compromise** (Out-of-scope #2):

- **Disk / hosting-provider / OS storage-volume scanners (in scope):** Because
  content addressing ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
  [ADR 0003](./0003-storage-objects-and-application-entities.md)) gives every
  host the exact same CID and exact same raw ciphertext bytes for a given
  object, encrypting payloads under content `ObjectKey`s alone is **not
  enough** to defeat a disk scanner: a scanner holding a blocklist of known
  CIDs or SHA-256/BLAKE3 hashes of blacklisted ciphertext files — or scanning
  for Collective's unencrypted outer framing (`envelope_version`, `links`,
  `payload_codec`, `AccessEnvelope`) or local pin tables — would still flag
  any host storing those bytes in the clear on disk. Collective therefore
  requires durable `LocalStore` implementations (`collective-storage-fs`) to use
  **per-host encryption at rest and on-disk blinding** keyed by a
  **host-local storage key** (strictly independent of content `ObjectKey`s and
  never transmitted on the wire). Every stored object, CID lookup index,
  cached access envelope, and local pin/placement record is encrypted/blinded
  at the `LocalStore` disk boundary so cold/offline disk scans, VPS/cloud
  volume scans, and OS file/hash scanners find zero plaintext, zero
  recognizable Collective object framing, zero raw known-CID or ciphertext
  hash matches, and zero readable pin metadata.
- **Active network content scanners (in scope, posture-dependent):** An active
  scanner crawling Public Commons or probing peers directly with a known
  blacklisted CID is blocked outright on **Private Communities** (uninvited
  peers fail admission before any CID lookup). On **Public Commons** (for
  either plaintext or capability-encrypted public datasets), any host that
  publicly advertises or serves a CID will answer valid probes for that CID:
  Tor-only mode (with an unlinkable Tor-only public serving identity and
  `.onion` endpoint on dual-transport hosts) prevents the scanner from
  learning the host's IP address or finding any direct cross-transport
  identifier link to a directly advertised IP identity *(while probabilistic
  cross-transport attribution via correlated uptime, announcement bursts, or
  timing remains an explicit residual risk on dual-transport hosts, measured
  in Stage 3)*, capability-encrypted public datasets guarantee blind hosts
  hold and serve zero plaintext, and omitting any pin-versus-donated flag lets
  volunteers perform blind preservation without inspecting what shards contain
  (plausible deniability / involuntary blind hosting). Communities requiring
  zero probe detectability even against `.onion` endpoints must choose a
  Private Community pool **before publication** (migrating an already-public
  archive cannot erase prior public CID disclosure or copies retained by
  uncooperative Public Commons hosts, and requires authoring a newly encrypted
  DAG with fresh keys and fresh CIDs distributed strictly inside the Private
  Community for prospective outsider-CID protection).
- **Where live endpoint compromise begins (out of scope):** Per-host at-rest
  blinding defeats offline/cold disk inspection and naive storage-volume
  file/hash scans. A privileged VPS/hypervisor or OS-root adversary inspecting
  live process memory, tracing active syscalls, or intercepting plaintext on
  an unlocked reader device remains part of Out-of-scope #2 (*Compromised
  endpoint devices*) — although even under live memory inspection, blind
  storage-only hosts still hold **zero content `ObjectKey`s** in RAM, so
  encrypted collection plaintext remains unreadable to that host.

### Explicitly out-of-scope adversaries

To ensure communities and contributors never over-promise what encryption or
Tor can deliver, five adversary classes are explicitly **out of scope**:

1. **Global passive adversary (GPA) / internet-wide traffic correlation:**
   A state-level observer monitoring backbone links or **Autonomous Systems
   (ASes)** (major ISP routing domains) at *both* the reader's/publisher's
   edge and the serving peer's edge simultaneously — or controlling both Tor
   guard and rendezvous/exit paths — can correlate packet timing and byte
   volumes end to end even across Tor. Low-latency onion routing cannot stop
   a GPA; resisting a GPA requires high-latency mixnets and constant-rate
   cover traffic that would violate Collective's interactive opening speed
   and home-broadband hosting cost goals. Collective does **not** claim GPA
   resistance.
2. **Compromised live endpoint devices:** Live malware, rootkits, OS
   keyloggers, privileged hypervisor/VPS RAM extraction on a running unlocked
   host, or physical seizure of an unlocked reader device gives an attacker
   direct access to live decrypted plaintext, unlocked host-local storage
   keys in memory, and active reader private keys. Collective defends against
   offline/cold disk and storage-volume scanners via per-host `LocalStore`
   at-rest blinding (Adversary 7) and limits live-compromise blast radius
   through per-device reader keys (enabling single-device revocation per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   redacted and zeroized `ObjectKey` handling, hardened `0700` state
   directories
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)), and
   keeping content `ObjectKey`s completely off storage-only hosts — but
   cannot protect an already-compromised live endpoint.
3. **Retroactive revocation and uncooperative deletion:** As established in
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
   no protocol can erase plaintext or keys a former member saved while
   authorized, stop out-of-band copying, or force a hostile host to delete
   already-received historical ciphertext `R1`.
4. **Physical coercion and hardware side channels:** Coerced key disclosure,
   social engineering, and physical hardware attacks (electromagnetic, power,
   or microarchitectural probing beyond standard constant-time software
   cryptography in Step 3) are outside protocol scope.
5. **Complete internet blackouts, physical link severance, and total
   bridge/transport exhaustion:** While active blocking of Collective,
   default bootstrap peers, and public Tor guards *is* in scope via Arti Tor
   bridges and pluggable transports (Adversary 6), no live peer-to-peer
   transport can cross a physically severed network, a total national
   internet blackout, or a censor that simultaneously enumerates and blocks
   every bridge and pluggable transport reachable by a user. Even then,
   local-first offline reads of already-retained data continue working
   ([ADR 0001](./0001-decentralized-local-first-storage.md)).

## Privacy goals across four surfaces

Collective treats privacy as **four distinct surfaces** because protecting
one (for example, encrypting stored content) does not automatically protect
another (for example, hiding who holds or reads a collection).

### 1. Readers: offline silence, direct exposure, and scoped Tor circuits

- **Offline local-first baseline (both modes):** Opening any retained or
  pinned edition from `LocalStore` emits **zero network packets**
  ([ADR 0001](./0001-decentralized-local-first-storage.md)). Pre-pinning a
  sensitive book or sub-collection locally remains the strongest reader
  privacy defense Collective offers.
- **Direct mode (`direct`):** A reader dialing a peer directly reveals its
  network IP address (or NAT gateway IP) and the CIDs/shards it requests to
  that peer, and reveals destination peer IPs and coarse timing/volume to
  its local ISP (once Step 3 direct transport encryption / TLS lands, the
  ISP cannot read CIDs or wire frames; loopback/unencrypted test links offer
  zero wire confidentiality). Colluding passive peers contacted by the same
  IP can link those requests together. Direct mode therefore promises
  **content confidentiality** (on encrypted collections) and **fast opening
  speed**, not reader network anonymity.
- **Tor-only mode (`tor`) — resolving circuit correlation versus latency:**
  Contacted peers never see the reader's IP, and the reader's ISP cannot
  directly inspect requested CIDs or see which library peers or collections
  are accessed, resisting straightforward CID-based and holder-IP filtering
  (while timing/volume traffic classification, selective disruption, and
  bridge availability remain explicit residual risks). Where public Tor
  relays are blocked, `collective-tor` connects via configured Tor bridges
  and pluggable transports. To avoid both extremes
  (per-object circuit churn destroying `ttfp_p95_ms`, versus one eternal
  circuit linking every read forever), Tor-only readers enforce two rules:
  1. **Collection-and-window-scoped circuit isolation:** Outbound Tor
     circuits and ephemeral client credentials are isolated by the tuple
     `(collection_scope, destination_peer, rotation_window)` (where
     `rotation_window` bounds one short browsing session and rotates on
     collection switches, idle expiry, or explicit user session reset).
     Within one session reading one collection from one peer, keep-alive
     connection pooling ([ADR 0006](./0006-transport-independent-service-interfaces.md))
     reuses the 6-hop circuit across `R1 -> B1 -> P1` and chunked shard
     transfers. Across *different* collections or separate sessions, Arti
     opens fresh isolated circuits and ephemeral credentials so colluding
     peers observe no shared circuit, IP address, or client identifier across
     unrelated collections or rotated sessions.
  2. **Unlinked outbound read fetches:** Fetching immutable objects by CID
     never requires presenting the caller's long-lived inbound serving
     `PeerId` or `.onion` address. A contacted peer sees only an ephemeral
     session handle on that circuit — eliminating direct identifier reuse
     between what a branch *reads* and what it *serves*.
  - *Residual exposure accepted in Tor-only mode:* Separating circuits,
    credentials, and serving identifiers prevents **direct identifier reuse**,
    not all statistical correlation. A colluding peer serving multiple
    requests within a single `(collection_scope, destination_peer,
    rotation_window)` observes intra-session grouping (that *some* anonymous
    reader fetched `[R1, B1, P1]` together). Moreover, across separate
    circuits or rotated sessions, in-scope colluding observers still observe
    requested CIDs, timestamps, and announcements — so a distinctive rare CID
    request sequence, repeated polling cadence, or small anonymity set can
    still support probabilistic attribution without a global observer. Stage
    3's calibrated passive-observer estimator measures this residual risk
    directly; high-sensitivity readers reduce exposure further by striping
    reads across multiple peers or pinning whole books/shards locally.

### 2. Holders and pinners: per-collection pseudonyms and scoped discovery

If hosts broadcast shard holdings under one persistent global identity, even
one passive observer maps the entire network's holdings regardless of Tor.
Collective rejects global persistent holder identities in favor of
**collection-scoped identity and discovery**:

| Holder/pinner design option | Public commons visibility | Private collection visibility | Cross-collection linkability | Verdict |
| --- | --- | --- | --- | --- |
| **Global persistent `PeerId` + global announcements** | Full map of every branch's shards | Leaks every private collection holder to any public observer | Total (one ID ties all collections together) | **Rejected** |
| **Global persistent `PeerId` + blinded shard tokens only** | Public shards mapped | Hides collection identity from outsiders until CID/token leaks, but still groups all tokens per node | High (same signing key ties tokens across collections) | **Insufficient alone** |
| **Per-collection unlinkable `CollectionPeerId` + transport-isolated public serving + scoped discovery (chosen)** | Stable direct public-commons serving ID supports durable direct public preservation and fairness; Tor-only public holdings use a separate, unlinkable serving ID and `.onion` | Zero leakage to public outsiders; private shards announced only inside the invitation-gated collection pool | Zero direct identity, key, or endpoint overlap across collections or between direct-IP and Tor-only public roles *(residual uptime/timing correlation remains measured in Stage 3)* | **Chosen** |

Four normative rules govern holders and pinners:

1. **Unlinkable per-collection and transport-isolated host identities and
   endpoints:** A host serving directly advertised Public Commons collections
   uses a stable **direct public-commons serving identity** so peers can
   track storage durability and reciprocal service over time. Any **Tor-only
   Public Commons holdings** (such as censored capability-encrypted public
   archives) must use a cryptographically unlinkable **Tor-only
   public-commons serving identity** and `.onion` endpoint that shares zero
   keys, signatures, or endpoint addresses with any directly advertised IP
   identity — a host must never advertise a direct IP endpoint and a Tor-only
   public `.onion` endpoint under the same identity, or mix direct-advertised
   and Tor-only public holdings on one serving identity (so advertisements,
   keys, signatures, and endpoints provide zero direct cross-transport
   identifier link between a dual-transport volunteer's direct IP and its
   Tor-only holdings). For each Private Community it participates in, the host
   generates an independent, cryptographically unlinkable
   **`CollectionPeerId`** — and in Tor mode, an independent v3 `.onion`
   service endpoint — sharing zero keys, signatures, or endpoint addresses
   with any public-commons identity (direct or Tor-only) or any other private
   collection. *(Cryptographic and endpoint separation guarantees zero direct
   identifier overlap across collections and transports; probabilistic
   cross-collection or cross-transport holder attribution via correlated
   online/offline churn, announcement bursts, or traffic timing remains an
   explicit residual risk measured in Stage 3.)*
2. **Never expose Private Community CIDs or shards on the Public Commons:**
   Root CIDs, child CIDs, shard identifiers, access envelopes (`E1`, `E2`),
   and holder records for a Private Community never enter Public Commons
   discovery, gossip, object transfers, or uninvited public-commons peers.
   Because [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) and
   [ADR 0003](./0003-storage-objects-and-application-entities.md) require
   every storage host to verify an object's real raw-byte CID and visible
   child `links`, blinding a lease tag cannot hide private CIDs or DAG
   structure from an external host. Therefore, any external blind storage
   helper assisting a Private Community **must** be admitted into the
   collection's scoped private peer pool using a helper-only network
   admission credential (zero `ObjectKey` read keys) — keeping uninvited
   Public Commons observers and active network content probers strictly at
   zero private-CID exposure (`outsider_private_leak_count == 0`). *(By
   contrast, a **capability-encrypted public dataset** is intentionally
   distributed on the Public Commons without invitation gating — protecting
   blind hosts from storing plaintext while accepting that its CIDs are
   publicly queryable on Public Commons unless the community publishes inside
   a Private Community pool from the start, or migrates prospective editions
   to a newly encrypted DAG with fresh keys and fresh CIDs inside a Private
   Community.)*
3. **Never advertise why a host keeps a shard:** Local user pins (keeping a
   specific sensitive manuscript offline per
   [ADR 0001](./0001-decentralized-local-first-storage.md)) stay strictly in
   host-local `LocalStore` records
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)). Peer
   announcements report only *which shards a host is willing to serve*,
   never a flag distinguishing "personally pinned" from "donated blind
   preservation space". On capability-encrypted public datasets, this rule
   preserves plausible deniability for volunteers performing involuntary or
   automated blind preservation without inspecting shard contents.
4. **Blind local storage at rest against disk/content scanners:** To defeat
   disk, hosting-provider, and OS storage-volume scanners looking for
   plaintext, Collective object framing, known blacklisted CIDs/ciphertext
   hashes, or local pin lists, `LocalStore` (`collective-storage-fs`) must
   use **per-host encryption at rest and on-disk blinding** keyed by a
   host-local storage key (strictly separate from content `ObjectKey`s). All
   stored objects, CID indexes, cached envelopes, and local pin records are
   encrypted/blinded on disk while preserving canonical bare-`Cid` raw-byte
   interfaces in memory.

### 3. Publishers and editors: decoupling authorship from network origin

Publishing a correction `R2` or access envelope `E2` carries two distinct
deanonymization channels: **in-object metadata** and **network-origin
("first-seer") leakage** (inferring who created an object because they were
the first peer seen announcing or pushing it).

- **Zero host or author metadata in object envelopes:** Visible envelopes
  contain only `envelope_version` and sorted bare child CIDs
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)); access
  envelopes use recipient-anonymous slots
  ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
  Where future Step 3 signed collection heads authenticate authorized
  editors, the **editor signing key** must be strictly separate from any
  network `PeerId` or `.onion` key (and communities may use pseudonymous or
  role-scoped editor keys).
- **Direct mode:** Pushing or announcing `R2` directly over TCP exposes the
  publisher's IP and serving identity to the first contacted peers. Direct
  mode does **not** promise publisher network anonymity.
- **Tor-only mode — decoupled stem/relay publish handoff:** To blunt
  first-seer leakage without adding consensus, Tor-only hosts publishing a
  sensitive edition (`P2`, `B2`, `R2`, `E2`):
  1. Push new objects over a **fresh, isolated outbound Tor circuit**
     unlinked from the publisher's serving `.onion` and reader circuits;
  2. Hand the new edition first to one or two randomly selected collection
     peers (**stem/relay handoff**) with short randomized timing jitter so
     broader gossip begins from those relays rather than simultaneously from
     the author's own serving identity.
  - *Accepted limitation:* If the randomly chosen first stem peer happens to
    be among a collection's 10% infiltrated colluding observers, that peer
    observes an anonymous inbound Tor circuit introducing `R2` first. It
    still does **not** learn the publisher's IP address or serving `.onion`,
    but across many repeated publications in a tiny collection, timing
    patterns remain a bounded residual risk evaluated in Stage 3 and
    security reviews.

### 4. Structural and access metadata: accepted visibility and optional mitigations

[ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md), and
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
intentionally keep outer structural framing visible so untrusted hosts can
verify, shard, replicate, and garbage-collect private editions without keys.
The table below fixes the exact metadata boundary:

| Metadata category | Visible to raw-object holders? | Hard guarantee or accepted risk | Optional writer-side mitigation (zero host/format change) |
| --- | --- | --- | --- |
| **Plaintext, titles, filenames, page order, schemas** | **No** (on encrypted objects) | **Hard guarantee:** encrypted under key-committing AEAD; links sorted canonically by CID bytes, never page order. | None needed (default for encrypted collections). |
| **Decryption keys (`ObjectKey`) and reader identities** | **No** | **Hard guarantee:** keys stay strictly inside encrypted payloads (`ObjectRef::Keyed`); access envelopes use **key-private (recipient-anonymous)** wrapping whose ciphertext reveals nothing about which recipient public key it targets. | None needed (default per [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)). |
| **Local pin vs. donated blind shard** | **No** | **Hard guarantee:** never transmitted in object or discovery protocols. | None needed. |
| **DAG shape & cross-edition reuse (`links`)** | **Yes** | **Accepted by design:** holders see child counts, tree depth, and shared children (`R1` and `R2` both linking `Q` and `A`), showing which subtree changed. | Periodic eager re-encryption / full-subtree rewrites when hiding edit locality outweighs bandwidth and citation retention. |
| **Object ciphertext sizes & `payload_codec` headers** | **Yes** | **Accepted by design:** exact raw byte lengths and `(serialization, compression, encryption)` labels are visible, allowing coarse size-fingerprinting of known documents or tiny edits. | Uniform block chunking + power-of-two/bucketed padding on sensitive leaf chunks; `compression = none` on sensitive mixed-input objects (extending ADR 0010's default for key-bearing metadata nodes). |
| **Access-envelope links & upper-bound slot count (`E1`, `E2`)** | **Yes** | **Accepted by design:** holders see `E1 -> [R1]` (plus subgroup links) and an upper bound on direct recipient slots from `E1`'s size, never who the recipients are. | Pad slot lists to fixed power-of-two buckets with indistinguishable random **decoy slots** so single-member additions or revocations do not change slot count; use subgroup envelopes ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)). |
| **On-disk framing, known CIDs, ciphertext hashes & local pins** | **No** (every durable account store) | **Hard storage-volume guarantee (in scope):** host-local encryption/blinding eliminates plaintext, recognizable Collective framing, raw known-CID/ciphertext-hash matches, and cleartext pin records in the store *(live memory extraction on a compromised endpoint remains Out-of-scope #2)*. | None. [ADR 0025](./0025-local-store-protection.md) requires this even for plaintext public editions. |

Applying padding and decoy slots trades away `storage_gb_per_useful_gb` and
`traffic_gb_per_useful_gb` for tighter metadata privacy, so they remain
**opt-in writer profiles** for high-sensitivity collections rather than
mandatory overhead on 50 TB public-domain archives.

### Direct mode versus Tor-only mode promises

| Security or privacy property | Direct mode (`direct` — Step 3 TLS-authenticated TCP) | Tor-only mode (`tor` — Arti onion services, circuits & bridges) |
| --- | --- | --- |
| **Content integrity (`corrupt_accepted_count == 0`)** | Guaranteed (raw-byte CID hash verified before parsing) | Guaranteed (identical core verification) |
| **Content confidentiality (private & capability-encrypted collections)** | Guaranteed against blind hosts via [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) AEAD (plus anonymous envelopes for Private Communities) | Guaranteed against blind hosts via [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) AEAD (plus anonymous envelopes for Private Communities) |
| **Local ISP cannot read CIDs or wire payloads** | Guaranteed once Step 3 direct link encryption (TLS) lands *(not on cleartext loopback test links)* | Guaranteed (all peer traffic encrypted through Tor) |
| **Local ISP cannot see contacted library peer IPs** | **Not protected** (ISP sees peer IPs and timing/volume) | **Protected** (ISP sees Tor guard or bridge traffic only) |
| **Resisting general network blocking (IP/port, DPI, Tor guard & bootstrap blocking)** | **Not protected** (censoring ISP can block peer IPs/ports or fingerprint direct handshakes) | **Resists straightforward blocking** via first-class Arti **Tor bridges**, **pluggable transports**, and **censorship-resistant bootstrap** (out-of-band/peer-seeded hints; no single chokepoint); individual bridge availability/enumeration and advanced traffic classification remain explicit residual risks (complete internet blackouts out of scope) |
| **Resisting targeted ISP blocking of a specific dataset** | **Not protected** (ISP can block known holder IPs, or filter pre-TLS CIDs) | **Confidential CID requests; resists straightforward CID/holder-IP filtering** (encrypted Tor circuits prevent direct CID inspection and holder-IP blocking; timing/volume traffic classification, selective disruption, and bridge availability remain explicit residual risks) |
| **Resisting disk / storage-volume content scanners** | **Required for every durable account store** (zero plaintext, framing, known-CID/hash matches or cleartext pins in the store; live endpoint compromise out of scope) | **Required for every durable account store** (identical disk boundary; live endpoint compromise out of scope) |
| **Resisting active network content probers (known-CID probes)** | **Limited on Public Commons** (prober learns host's real IP serves a public CID); **Blocked on Private Communities** (admission gate rejects uninvited probers) | **IP-hidden on Public Commons** (prober learns only that a `.onion` serves a public CID, with no direct IP or cross-transport identifier link on dual-transport hosts — probabilistic cross-transport correlation via correlated uptime, announcement bursts, or timing remains a residual risk measured in Stage 3; blind hosts hold zero plaintext on capability-encrypted datasets); **Blocked on Private Communities** (admission gate rejects uninvited probers) |
| **Contacted peers cannot see reader/holder IP** | **Not protected** (contacted peers see caller IP / NAT IP) | **Protected** (contacted peers see anonymous Tor circuits / `.onion` endpoints only) |
| **Cross-collection reader/holder identifier separation** | **Not protected** against colluding peers observing same IP | **Direct circuit/credential/identity separation enforced** via per-collection pseudonyms, separate `.onion` endpoints, and collection-scoped circuits *(request-pattern, uptime/timing, and small-anonymity-set correlation remain residual risks measured in Stage 3)* |
| **Publisher network-origin protection** | **Not protected** against contacted first-seer peers | **Mitigated** via isolated outbound circuits + stem/relay handoff (bounded residual timing risk) |
| **NAT-restricted inbound serving** | **Not supported** (outbound-only; bucketed separately in ADR 0008) | **Supported** (Arti onion services accept inbound connections behind NAT) |
| **Structural prevention of clearnet IP leaks** | N/A (direct TCP dialer active) | **Guaranteed** (`TransportRouter` registers no direct TCP dialer per [ADR 0006](./0006-transport-independent-service-interfaces.md)) |
| **Global Passive Adversary (GPA) resistance** | **Out of scope** | **Out of scope** |
| **Opening speed & latency posture** | Lowest latency (`ttfp_p95_ms`), best for public-domain speed | Higher setup & RTT latency (higher still over bridges/pluggable transports), amortized by session-scoped circuit reuse |

**Dual-transport isolation invariant:** A branch running both direct TCP and
Tor (for example, serving public-domain books over fast direct fiber while
hosting a censored capability-encrypted public archive or participating in a
private manuscript collection over Tor) must **never** advertise a direct IP
endpoint and **any** Tor-only `.onion` endpoint — whether for Tor-only Public
Commons holdings or for a Private Community — under the same `PeerId`, must
keep its Tor-only public serving identity and `.onion` endpoint
cryptographically unlinkable from any directly advertised identity, and must
route all traffic for Tor-only public holdings and Private Communities
strictly through the Tor backend. Violating this invariant creates a trivial
direct identifier link tying the `.onion` endpoint's holdings straight to the
host's direct IP; enforcing it guarantees zero direct cross-transport
identifier overlap (`identity_or_endpoint_overlap_count == 0`,
`circuit_isolation_violation_count == 0`), while probabilistic
cross-transport holder attribution via correlated uptime, announcement bursts,
or timing remains an explicit residual risk measured in Stage 3
(`cross_collection_holder_link_rate`).

## Resolving anonymity versus abuse resistance

### Comparing architectural stances

To stop Sybil clusters, request floods, tarpits, and false storage claims
without sacrificing honest minority cohorts or Tor anonymity, we compared
three stances:

| Stance | Sybil & flood resistance | Public-domain onboarding & pool size | Private collection privacy | Collateral risk to lossy/NAT/Tor cohorts | Verdict |
| --- | --- | --- | --- | --- | --- |
| **1. Open global network + global reputation/ban lists** | Weak (Sybil slander games shared reputation; IP bans break Tor and shared NAT) | High | Poor (outsiders observe private announcements) | High (global bans easily isolate flaky mobile or Tor branches) | **Rejected** |
| **2. Strictly invitation-only networks for everything** | Strong (admission gates Sybil entry) | **Poor** (manual invitations block small branches from joining a 50 TB public-domain archive and fragment durability pools) | Strong | Low | **Rejected** |
| **3. Hybrid two-posture model + local evidence-based defense (chosen)** | Strong in both postures (verified storage work + local caps on Public Commons; admission gate + local caps on Private Communities) | High on Public Commons (zero invitation friction; full shared pool) | Strong on Private Communities (outsiders see zero private metadata; blind helpers invited without keys) | Low (explicit fault separation and bounded newcomer pool protect minority cohorts) | **Chosen** |

### Two network postures and orthogonal dataset encryption modes

Collective deliberately keeps **network admission posture** (who may join
discovery and replication) orthogonal to **content encryption mode**
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
`ObjectRef::Public` versus `ObjectRef::Keyed` capability DAGs). That
separation supports openly accessible yet locally censored archives without
forcing them either into cleartext storage or behind manual Private Community
invitations:

1. **Public Commons (open join):** Any branch may join, read, and contribute
   storage without manual administrator approval. Because identities are
   free to create, **no host trusts an unverified identity or self-reported
   shard claim**. Durability relies on verified, ongoing proof-of-storage
   challenges and maturation; serving bandwidth relies on strict local caps
   and local reciprocal priority. Public Commons supports **both** public
   dataset modes with zero format changes to
   [ADR 0003](./0003-storage-objects-and-application-entities.md),
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md), or
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md):
   - **Plaintext public datasets (`encryption = none`,
     `ObjectRef::Public`):** Retains
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     zero-key-overhead public-domain mode (no access envelopes, zero key
     management, natural cross-writer deduplication) for open archives where
     minimal complexity matters and host content scanning is not a concern.
   - **Capability-encrypted public datasets (`encryption != none`,
     `ObjectRef::Keyed` capability DAG):** Uses
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     existing capability-linked object graph independently of Private
     Community admission gating so publicly accessible datasets that are
     censored in specific locales (for example, an open LGBTQ+ resource
     archive) can be hosted by blind volunteers who never store or serve
     inspectable plaintext.
     - *Host boundary:* All object payloads are AEAD-encrypted
       (`encryption != none`); blind storage hosts verify raw-byte CIDs,
       traverse visible bare-`Cid` `links`, shard, replicate, and answer
       proof-of-storage checks with zero `ObjectKey`s and zero changes to
       bare-`Cid` host interfaces.
     - *Open reader distribution (amending
       [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)):*
       Plaintext public datasets continue using ADR 0011's key-free
       `collective://public/<R1>` links (defaulting to `direct`).
       Capability-encrypted public datasets **never** embed raw `ObjectKey`
       bytes into `collective://public/...` URLs, unmarked `<cid>:<key>`
       strings, or positional CLI `argv` (preserving ADR 0011's uniform
       zero-`argv`-secret guard and Stage 4 secret-hygiene CI checks, and
       keeping sensitive censored-archive keys out of shell histories and
       process lists), and **never** transmit `ObjectKey` bytes over
       `PeerTransport`, discovery, gossip, or storage-host channels
       (`wire_key_or_pin_leak_count == 0`). Instead, read access is
       distributed openly on the reader side via a downloadable **public
       capability bundle** (`*.collective-bundle`, added to ADR 0011's
       shareable artifact set) containing the root
       `ObjectRef::Keyed(Cid, ObjectKey)`, a mandatory `net=tor` transport
       lock, `.onion` peer hints, and optional Arti Tor bridge /
       pluggable-transport hints. Readers onboard via
       `collective join ./archive.collective-bundle` (or via stdin / a
       dedicated file descriptor in automation; no separate secret passphrase
       is required because read access is intentionally public, unlike
       private `*.collective-grant` delegations, keeping Day-1 CLI onboarding
       at 4 steps with zero administrator approvals). Before initiating
       **any** network dial or peer lookup, `collective join` validates and
       enforces the bundle's mandatory `net=tor` lock
       (`direct_tcp_dials == 0`), imports any bundled bridge/pluggable-
       transport hints, rejects clearnet-only peer hints cleanly without
       attempting a direct dial, and displays ADR 0011's
       `Network: Tor-only (Arti; direct IP disabled)` badge.
     - *Required companion defenses:* Because root and child CIDs are shared
       openly on Public Commons, capability-encrypted public datasets **still
       require per-host `LocalStore` encryption at rest / on-disk blinding**
       to prevent disk scanners from matching known blacklisted CIDs or raw
       ciphertext hashes on disk, and require **Tor-only mode** (with bridges
       and pluggable transports where Tor is blocked, and a separate,
       unlinkable Tor-only public serving identity and `.onion` endpoint on
       any dual-transport host) so ISPs and active network probers learn no
       host IP and find no direct cross-transport identifier link (retaining
       probabilistic cross-transport attribution via correlated behavior on
       dual-transport hosts as a Stage 3 residual risk). When a community
       also needs to block uninvited network probers from querying whether an
       endpoint holds a blacklisted CID, it must choose an invitation-gated
       **Private Community** **before publication**; migrating an
       already-public dataset cannot retract previously disclosed CIDs or
       copies retained by uncooperative Public Commons hosts, so prospective
       outsider-CID protection requires authoring a newly encrypted DAG with
       fresh keys and fresh CIDs distributed strictly inside the Private
       Community.
     - *Explicit trade-offs:* Anyone who obtains the publicly shared
       capability bundle (`*.collective-bundle`) containing
       `ObjectRef::Keyed(Cid, ObjectKey)` can decrypt and read the dataset —
       so capability-encrypted public datasets protect **blind storage hosts
       and defeat plaintext host/network scanners**, not confidentiality
       against an adversary who already holds the public bundle. In addition,
       fresh random per-object keys
       ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
       preclude plaintext cross-writer deduplication across independent
       writers without opt-in convergent encryption (while preserving
       cross-edition structural reuse `R1 -> R2` within a collection).
2. **Private Community (invitation-only peer pool):** Joining the
   collection's discovery, gossip, and replication pool requires a
   **collection-scoped network admission credential** granted by an
   authorized community steward and verified directly between peers without
   contacting a central gatekeeper server
   ([ADR 0001](./0001-decentralized-local-first-storage.md)). Crucially, this
   network admission credential is **orthogonal to
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
   read decryption keys**:
   - An **authorized reader/editor** holds both a network admission
     credential (to reach the private peer pool) and a slot in `E1`/`E2` (to
     decrypt content).
   - An **invited blind storage helper** holds a network admission credential
     only — letting a trusted sister library donate 500 GB to preserve
     encrypted manuscripts (or probe-resistant censored archives) while
     keeping zero read keys and keeping uninvited internet Sybils and active
     network content scanners completely outside the peer pool.
   - Revoking a member's read access (`E2`) and revoking their network
     admission credential are independent operations (typically performed
     together when a volunteer departs, while keeping [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     cryptographic forward revocation decisive even if a former member still
     receives raw bytes).

| Dataset & network mode | Network admission | Content encryption ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) | Host plaintext exposure | Public CID probe exposure | Typical use |
| --- | --- | --- | --- | --- | --- |
| **Plaintext public dataset** | Open Public Commons | `encryption = none`, `ObjectRef::Public` | Plaintext visible to hosts (blinding protects disk only) | Publicly queryable | Public-domain books and open science archives |
| **Capability-encrypted public dataset** | Open Public Commons | `encryption != none`, `ObjectRef::Keyed` DAG; public `*.collective-bundle` (`net=tor`) | **Zero plaintext** on blind hosts (disk blinded via `LocalStore`) | Publicly queryable by CID (IP hidden over Tor; no direct cross-transport ID link; residual dual-transport timing/uptime risk) | Openly readable censored archives (e.g., LGBTQ+ resources) hosted by blind volunteers |
| **Private Community collection** | Invitation-gated peer pool | `encryption != none`, `ObjectRef::Keyed` DAG + anonymous `AccessEnvelope` | **Zero plaintext** on blind hosts (disk blinded via `LocalStore`) | **Blocked** (`outsider_private_leak_count == 0`) | Restricted manuscripts, private community archives, or censored datasets requiring probe resistance |

### Five unified cohort-safe abuse-defense rules

Every downstream Step 2 protocol must obey five rules so abuse resistance
works identically across direct TCP and Tor without contradicting anonymity
or starving honest minority cohorts:

1. **Separate provable malice from ambiguous transport flakiness:**
   - **Hard local penalties** (immediate stream/connection drop, priority
     shedding, bounded local cooldown/quarantine) trigger **only** on
     provable protocol violations: `IntegrityMismatch` (bytes failing CID
     hash), `MalformedResponse` (framing violation, byte-cap overrun,
     illegal wire syntax), failed proof-of-storage challenges on claimed
     holdings, or active request floods exceeding local rate caps.
   - **Soft, bounded, fast-decaying backoff** (never permanent blocklisting
     or peer-set eviction) applies to ambiguous network faults:
     `Unreachable`, `TimedOut`, `Overloaded`, high RTT, or mid-stream TCP /
     Tor circuit collapse. This ensures honest `mobile_lossy`, `nat_outbound`,
     and `tor_only` peers remain connected and within
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s
     `worst_cohort_read_success_delta` and `honest_peer_isolation_rate`
     floors.
2. **Partition serving capacity instead of hard-denying anonymous or new
   peers:** Because Tor-only readers use ephemeral unlinked identities and
   newcomer branches start with zero history, hosts must **never** require a
   long-lived identity or prior serving balance merely to read objects.
   Instead, each host partitions outbound serving capacity into:
   - an **established/reciprocal pool** prioritizing peers that demonstrably
     serve verified objects or pass storage challenges, and
   - a **protected bounded best-effort / newcomer pool** (rate-limited
     globally and per-circuit) so anonymous readers and newly joined
     branches continue succeeding even during an active flood, while
     flooders cannot starve established peers.
3. **Make Sybil defense work without IP addresses on Tor — and distinguish
   observed possession from independent durability:** IP/subnet diversity
   checks may assist direct-TCP peer tables, but Tor-only connections have
   **no client IP addresses**. Therefore Sybil resistance for routing,
   discovery, and replica placement must **never** depend solely on IP
   filtering. Downstream protocols must combine:
   - active **proof-of-storage challenges** (randomized slice/object
     verification bound to exact held bytes — never trusting unverified
     "I have shard X" announcements),
   - **maturation / tenure weighting** (preferring peers with sustained
     verified uptime and challenge history over newly minted pseudonyms when
     filling peer-table buckets or durability placement slots),
   - **replica-independence and anti-correlation controls** before using peer
     claims to justify local-copy reclamation: randomized challenges and
     tenure prove **recent access to intact bytes (observed possession)**,
     *not* that multiple mature pseudonyms occupy independent storage failure
     domains or honest routing identities. Because one colluding operator can
     back multiple mature pseudonyms with a single shared disk copy (or proxy
     challenges to one backend), counting correlated pseudonyms toward
     `k_target` and reclaiming a local copy can drop real durability below
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s distinct-honest-
     host requirement. Downstream placement, proof-of-storage, and
     reclamation ADRs must address correlated identities explicitly (for
     example, unique-replica or time-bounded storage proofs, over-replication
     safety margins above `k_target` on open Public Commons, diversity
     signals where available, and conservative reclamation rules that do not
     delete a branch's copy solely on uncorroborated open-pool claims), and
   - admission gating on Private Communities (bounding Sybil multiplication
     structurally).
4. **Keep local observations local — no global ban lists or consensus
   reputation:** Every host scores peers strictly from its own direct
   interactions (verified bytes delivered, passed storage challenges,
   observed protocol faults). Avoiding shared global blacklists eliminates
   Sybil slander attacks and preserves
   [ADR 0001](./0001-decentralized-local-first-storage.md)'s zero-consensus
   autonomy.
5. **Enforce unconditional local-sovereignty resource caps and bounded stream
   progress:** Local storage budgets (`busiest_storage_utilization <= 100%`),
   pin protection (`pinned_eviction_count == 0`), per-peer and global
   concurrency semaphores, `max_response_bytes`, `open_timeout`, and
   `idle_chunk_timeout`
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)) apply
   unconditionally before expensive hashing or disk writes. Because a
   **trickling tarpit** that opens promptly and emits tiny chunks just inside
   `idle_chunk_timeout` — or a **never-completing tarpit** that sustains a
   minimum byte rate indefinitely when `max_total_bytes` is omitted
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)) — can pin a
   concurrency slot indefinitely without tripping `open_timeout` or
   `idle_chunk_timeout`, hosts must **also** enforce a strict **finite
   per-stream lifetime ceiling** via `BoxChunkStream` cancellation: either an
   explicit finite **`max_stream_duration`**, or a **finite `max_total_bytes`
   cap paired with a windowed minimum-progress rate floor
   (`min_bytes_per_window` after an initial startup grace period)** whose
   combination implies a finite maximum stream lifetime (hosts may combine
   both so slow tricklers drop early while `max_stream_duration` still caps
   total duration; a minimum-progress floor alone without a finite byte or
   duration cap is **not** sufficient). Calibrate those lifetime, byte, and
   progress bounds conservatively for slow honest cohorts (`mobile_lossy`,
   `tor_only`), treating slow-progress or lifetime cancellation as soft
   backoff and peer switching (never a permanent ban) so congested honest
   peers are not isolated while tarpits release every concurrency permit
   within a strict finite bound. Flooders are shed immediately with
   `Overloaded`.

### Requirements contract for downstream Step 2 and Step 3 ADRs

| Downstream Step 2 / Step 3 ADR | Mandatory rules inherited from this threat model |
| --- | --- |
| **Transport (`collective-tor`) and bootstrap** | Provide first-class **Tor bridge** and **pluggable-transport** configuration via Arti in `collective-tor` to resist IP/port blocking, DPI/protocol fingerprinting, and public Tor guard blocking. Eliminate any single central bootstrap chokepoint: support multi-seed, peer-seeded, and out-of-band / manually importable bootstrap hints (such as peer `.onion` addresses, bridge lines, and community seed bundles). Guarantee `TransportRouter` registers no direct TCP dialer in `tor` mode ([ADR 0006](./0006-transport-independent-service-interfaces.md)). |
| **Storage (`LocalStore` / `collective-storage-fs`)** | Require **per-host encryption at rest and on-disk blinding** for every durable account store under [ADR 0025](./0025-local-store-protection.md), using a host-local storage key (strictly independent of content `ObjectKey`s and never transmitted on the wire). Encrypt/blind stored raw objects, CID lookup indexes, cached access envelopes, and local pin/placement metadata so offline/cold disk scans and hosting-provider storage-volume scanners find zero plaintext, zero recognizable Collective object framing (`envelope_version`, `links`, `payload_codec`, `AccessEnvelope`), zero raw known-CID or raw ciphertext-hash matches, and zero cleartext pin lists — while preserving the canonical bare-`Cid` in-memory `LocalStore` trait contract with zero wire-format changes. |
| **Joining, membership, and UX walkthrough** | Reconcile open-join **Public Commons** and invitation-gated **Private Communities** with [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) (amended by this record): plaintext public datasets keep key-free `collective://public/...` links (defaulting to `direct`); **capability-encrypted public datasets** (`ObjectRef::Keyed` DAG) onboard via an open file-based **public capability bundle** (`*.collective-bundle`, imported via `collective join <bundle-file>` or stdin/file descriptor — never raw `ObjectKey` bytes in CLI `argv`, unmarked `<cid>:<key>` URLs on stdout, or key-free `collective://public/...` links), enforcing the bundle's mandatory `net=tor` lock and any bridge/pluggable-transport hints **before** any network activity (`direct_tcp_dials == 0`), rejecting clearnet-only peer hints without dialing, isolating the collection onto an unlinkable Tor-only identity/endpoint on dual-transport hosts, verifying zero `argv` secrets and `direct_tcp_dials == 0` in Stage 4 walkthrough manifests, and strictly forbidding `ObjectKey` transmission over peer discovery, gossip, or storage-host channels (`wire_key_or_pin_leak_count == 0`). Separate collection network admission credentials from [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) read keys so external blind storage helpers join the scoped private pool without decryption keys. Keep Public Commons Day-1 onboarding free of manual administrator approvals. |
| **Cryptographic node identity** | Support multiple cryptographically unlinkable identities per physical host: optional direct public-commons serving identity, an unlinkable Tor-only public-commons serving identity and `.onion` endpoint (never sharing keys, signatures, or advertisements with any directly advertised IP identity), distinct per-collection `CollectionPeerId` (and dedicated Tor `.onion`) per Private Community, and unlinked ephemeral outbound reader/publish identities (`identity_or_endpoint_overlap_count == 0`). Never reuse a node's transport `PeerId` key as a content-edition editor signing key. Forbid advertising a direct IP endpoint and **any** Tor-only `.onion` endpoint (public or private) under one identity, and forbid mixing direct-advertised and Tor-only public holdings on one serving identity. Pair direct TCP identities with authenticated transport encryption (TLS) in Step 3. |
| **Discovery and routing** | Isolate Private Community announcements, object transfers, and visible child `links` strictly inside the collection's peer pool (`outsider_private_leak_count == 0` across 100% of simulated emissions) and require external blind helpers for private collections to join that pool rather than leaking private CIDs onto Public Commons. Keep Tor-only public holdings strictly isolated on their unlinkable Tor-only serving identity and Tor transport backend, never routing them over direct TCP connection pools or advertising them under a direct-IP identity. Never transmit `ObjectKey`s (including public-dataset root keys) or a protocol flag separating user-pinned objects from donated blind shards (`wire_key_or_pin_leak_count == 0`). Enforce Sybil-resistant, multi-path peer-table diversity that operates without client IPs on Tor and resists targeted single-dataset discovery suppression (including out-of-band peer hints). Support collection-and-window-scoped Tor circuit isolation and isolated-circuit stem/relay handoff for sensitive publishing (`circuit_isolation_violation_count == 0`). |
| **Fairness and resource management** | Use strictly local accounting (no global reputation consensus). Split serving bandwidth into an established/reciprocal pool plus a protected bounded newcomer/anonymous-reader pool. Include Tor-enabled NAT hosts as symmetric contributors. Enforce cohort-aware finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` paired with `min_bytes_per_window`) alongside `open_timeout` and `idle_chunk_timeout` so individual concurrency-permit holding durations stay strictly bounded, and use soft, fast-decaying backoff on `Unreachable`/`TimedOut`/`Overloaded` and lifetime/slow-progress cancellations so lossy mobile, NAT, and Tor (including bridged-Tor) cohorts stay within ADR 0008's fairness and isolation floors. |
| **Abuse resistance and proof of storage** | Distinguish hard provable faults (`IntegrityMismatch`, `MalformedResponse`, failed challenges, flood caps) from soft transport flakiness. Require finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` paired with `min_bytes_per_window`) so neither sub-floor trickling nor minimum-rate never-completing tarpits can pin concurrency permits indefinitely inside `idle_chunk_timeout`. Distinguish **observed byte possession** (demonstrated by randomized proof-of-storage challenges and tenure) from **independent durable replicas** on distinct honest hosts ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)): require placement, proof-of-storage, and reclamation designs to address correlated/colluding identities sharing storage before counting claims toward `k_target` or authorizing local-copy reclamation, and verify resistance to false claims, shared-storage Sybils, targeted dataset suppression, and **eclipse attacks** (surrounding an honest host's peer connections with hostile identities to isolate it from honest peers) in Stage 3. |

## Walkthrough: three concrete library deployments

The deployments below use the familiar
[library collection](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline)
entities from
[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0005](./0005-deterministic-simulated-network.md), and
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md):
edition `R1 -> [A, B1]`, town history `B1 -> [P1 ("1890"), Q]`, corrected
edition `R2 -> [A, B2, M]` with `B2 -> [P2 ("1891"), Q]`, and branches
**Oak**, **Cedar**, and **Pine** (behind NAT), plus a censored public
archive `C1` in Deployment 3.

### Deployment 1: plaintext public-domain archive over direct links and Tor

**Setup:** Public Commons posture (`encryption = none`, `ObjectRef::Public`,
no access envelopes). Oak (public fiber) publishes `R1`; Cedar (dual-transport
fiber) preserves shards; Pine (rural branch behind NAT) pins local town
history `B1` offline and fetches pages from the 10 GB atlas `A` on demand.
`10%` of public-commons peers are colluding passive observers (`O`), and
`20%` are active hostile peers (including corrupt-byte peer `X`, tarpits,
flooders, false-claim hosts, and a Sybil cluster). Pine tests both **Direct
mode** (outbound-only TCP with Step 3 TLS) and **Tor-only mode** (Arti).

1. **Offline read of pinned `P1` (both modes):** Pine opens `B1 -> P1` from
   `LocalStore`. Zero packets leave Pine — neither Pine's ISP nor any passive
   peer learns that anyone opened the town history.
2. **Remote fetch of unpinned atlas page over Direct mode:** Pine dials Cedar
   and `X` over direct outbound connections. `X` returns tampered bytes; Pine
   computes `hash(raw_bytes) != CID`, discards the bytes
   (`IntegrityMismatch`), applies a hard local cooldown to `X`, and fetches
   verified bytes from Cedar quickly. Pine's local ISP sees Pine's IP
   communicating with Cedar's and `X`'s IPs (though not the requested CIDs
   under Step 3 TLS). Any colluding observer `O` Pine dials learns Pine's
   NAT IP and the CIDs Pine requested from `O`.
3. **Remote fetch and serving over Tor-only mode:** Pine disables its direct
   dialer in `TransportRouter` and uses Arti exclusively. Pine opens an
   unlinked, collection-and-window-scoped outbound Tor circuit to fetch the
   atlas path (`R1 -> A -> page`), reusing that circuit across the session
   for acceptable `ttfp_p95_ms`, then switches to a fresh isolated circuit
   when browsing an unrelated collection. Pine's ISP sees only Tor guard
   traffic; `O` sees an anonymous circuit requesting atlas CIDs within one
   session, never Pine's IP or Pine's public-commons serving `.onion`.
   Meanwhile, Pine's serving `.onion` lets Pine serve public shards behind
   NAT symmetrically, while local caps, finite per-stream lifetime bounds,
   and proof-of-storage plus replica-independence rules bound flooders,
   trickling/never-completing tarpits, and false-claim Sybils without
   isolating honest lossy peers.

| Adversary in Deployment 1 | What it **can** learn or do (Direct mode) | What it **can** learn or do (Tor-only mode) | What it **cannot** learn or do (both modes unless noted) |
| --- | --- | --- | --- |
| **Local ISP / Wi-Fi observer** | Sees contacted peer IPs, connection times, and coarse transfer volumes (and payloads before Step 3 TLS). | Sees that Pine uses Tor and coarse aggregate bandwidth/timing only. | Cannot see offline local-first reads; under Tor-only cannot see which library peers or collections Pine contacts; under Step 3 TLS cannot read CIDs or page bytes. |
| **Colluding passive peers (`10%`)** | Learn Pine's IP/NAT IP and requested CIDs whenever Pine contacts them; link repeated requests from the same IP; see public shard holdings advertised on Public Commons. | See anonymous circuits requesting CIDs *within one* `(collection, peer, window)` session; see public-commons serving `.onion` shard listings; attempt probabilistic attribution from distinctive repeated request sequences, timing, or small anonymity sets across sessions. | In Tor-only mode, cannot learn Pine's IP, and receives no shared circuit, credential, or serving-identity link tying Pine's outbound reads to Pine's serving `.onion` or tying reads across unrelated collections or rotated sessions *(behavioral/timing correlation remains a bounded residual risk measured in Stage 3)*. Cannot tell pinned books from donated shards. |
| **Active hostile peers (`20%`: `X`, stall/trickling/non-completing tarpits, flooders, false claims, Sybils)** | Add bounded retry latency when dialed before local cooldown; hold an individual concurrency permit at most up to `open_timeout`, `idle_chunk_timeout`, or the finite per-stream lifetime bound (`max_stream_duration`, or finite `max_total_bytes` + `min_bytes_per_window`); consume bounded newcomer-pool bandwidth up to local rate caps; sustained colluding Sybils sharing one copy remain a residual correlated-replica / eclipse pressure tested in Stage 3. | Same bounded latency, individual permit-holding duration, peak slot-occupancy, and bandwidth impact (with cohort-calibrated Tor deadlines and slightly higher retry RTT). | Cannot pass corrupt bytes (`corrupt_accepted_count == 0`), pin concurrency permits indefinitely via trickling or minimum-rate non-completing streams, breach storage budgets or evict Pine's pinned `B1`, win `k_target` credit via unverified self-reported claims alone, or cause honest mobile/Tor branches to be permanently banned *(resisting sustained colluding Sybils sharing storage and preventing premature local-copy reclamation rely on downstream replica-independence and over-replication rules verified in Stage 3)*. |
| **Global passive adversary (out of scope)** | Correlates traffic end to end across the internet. | Correlates entry/exit timing end to end across Tor. | Explicitly out of scope; cannot forge valid CID hashes or tamper with verified editions. |

### Deployment 2: private manuscripts under 10% observers and 20% hostile peers

**Setup:** Private Community posture over Tor-only mode. Oak, Cedar, and Pine
collaborate on a sensitive private manuscript collection (`R1` encrypted per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
with recipient-anonymous access envelope `E1`, padded uniform leaf chunks,
`compression = none` on key-bearing nodes, and bucketed decoy slots in
`E1`/`E2`). Three additional participants stress every boundary:

- **Willow Branch:** an invited **blind storage helper** given a collection
  network admission credential to preserve shards over Tor, but omitted from
  `E1`/`E2` (zero read decryption keys).
- **Revoked volunteer `V`:** previously authorized to read `R1`, now revoked
  before Oak publishes corrected edition `R2` (`P2`: `"1891"`) plus a new
  restricted manuscript `M` and updated envelope `E2`. `V` retained `R1` keys
  and still obtains raw bytes of `E2`, `R2`, `B2`, `P2`, and `M`.
- **Adversaries:** `10%` colluding passive observers — evaluated both as
  **public-commons outsiders** and as worst-case **infiltrated observers**
  holding a storage-helper invite inside the private pool — plus `20%` active
  hostile peers (droppers, tarpits, flooders, corrupt-byte peers, false-claim
  hosts claiming to keep `M` after discarding it or proxying to a shared copy,
  and Sybil clones) and a
  **faulty/malicious editor** attempting an omitted link and a
  confidentiality downgrade (`ObjectRef::Keyed` pointing to
  `encryption = none`).

1. **Private pool isolation & blind preservation (Willow):** Oak, Cedar,
   Pine, and Willow each run an unlinkable per-collection `CollectionPeerId`
   and dedicated `.onion` service for this manuscript collection — sharing
   zero identities or endpoints with Public Commons. Willow verifies CIDs
   and sorted links, stores shards, and passes randomized proof-of-storage
   challenges without ever seeing manuscript titles, text, or reader names.
   Public-commons outsiders see **zero** announcements, object traffic, or
   CIDs for the manuscript collection (`outsider_private_leak_count == 0`).
2. **Offline revocation & Tor stem-relayed publish (`R2`, `M`, `E2`):** Oak
   decrypts `E1`'s editor roster offline, removes `PK_V`, encrypts `P2`, `M`,
   `B2`, and `R2` with fresh random per-object keys (reusing unchanged `Q`
   and `A` via lazy revocation, or optionally re-encrypting `A` into `A'`
   eagerly if `R1` is retired), pads `E2`'s slot list with decoy slots so
   the revocation does not even shrink the slot bucket, and pushes `E2`/`R2`/
   `B2`/`P2`/`M` over an **isolated outbound Tor circuit** via a random
   collection stem peer with jitter rather than announcing immediately from
   Oak's serving `.onion`.
3. **Reads and repair under 20% hostile peers & 10% infiltrated observers:**
   Pine fetches `E2`, `R2`, `B2`, `P2`, and `M` over a collection-scoped
   outbound Tor circuit. Flooders are shed at local rate caps (`Overloaded`);
   stalled tarpits trip `idle_chunk_timeout` while trickling and minimum-rate
   non-completing tarpits are cancelled by the finite per-stream lifetime
   bound (`max_stream_duration`, or finite `max_total_bytes` +
   `min_bytes_per_window`, with soft backoff so slow honest Tor peers are not
   banned); tampered objects hit `IntegrityMismatch`; false-claim hosts
   claiming to store `M` fail randomized proof-of-storage checks whenever
   they no longer retain recent access to intact bytes of `M`, while
   admission gating and downstream replica-independence / unique-replica
   retention rules guard against colluding hosts proxying challenges to a
   shared copy so Oak, Cedar, and Willow do not reclaim copies on
   uncorroborated or correlated claims, targeting `data_loss_fraction == 0%`
   across distinct honest hosts. Honest branches suffering transient Tor
   circuit drops receive soft backoff (`Unreachable`), never isolation. When
   the faulty/malicious editor injects an object where `ObjectRef::Keyed`
   references `encryption = none`, Pine hard-rejects it
   (`downgrade_accepted_count == 0`) and attributes the fault to the writer
   rather than penalizing honest serving peers; omitted links are flagged to
   Pine on decode ([ADR 0003](./0003-storage-objects-and-application-entities.md)).

| Adversary in Deployment 2 | What it **can** learn or disrupt | What it **cannot** learn or disrupt |
| --- | --- | --- |
| **Outsider `10%` passive observers (on Public Commons)** | Nothing about the manuscript collection (`outsider_private_leak_count == 0`: zero private CIDs, object transfers, or holder records appear on Public Commons). | Cannot discover the collection exists via Public Commons, cannot list its holders or shards, and receives zero shared identity or endpoint overlap tying Cedar's or Pine's public-commons identity to their private collection `.onion`s *(with residual cross-scope uptime/timing correlation bounded and measured in Stage 3)*. |
| **Infiltrated `10%` passive observers (inside the private pool)** | See private-pool shard announcements (`CollectionPeerId` -> shards), raw encrypted DAG structure (`R2` reusing `Q`/`A`), padded ciphertext sizes, bucketed `E2` slot upper bounds, intra-session anonymous Tor circuit CID sequences they serve, and (with `~10%` probability per publish if picked as stem hop) an anonymous Tor circuit introducing `R2` first; can also attempt probabilistic attribution from distinctive repeated CID request sequences, uptime/timing patterns, or small collection size. | Cannot decrypt plaintext, titles, or editor rosters; cannot learn recipient identities from `E1`/`E2`; cannot learn any branch's IP address; receives zero direct key, circuit, credential, or endpoint link tying a branch's private `.onion` to its public-commons identity or other private collections, or tying Pine's outbound reads to Pine's serving `.onion` *(behavioral, uptime/timing, and small-anonymity-set correlation remain bounded Stage 3 risks rather than mathematically eliminated)*; cannot tell user-pinned manuscripts from blind donated shards. |
| **Untrusted blind storage host (`Willow`)** | Sees raw encrypted bytes, `payload_codec` headers, sorted visible `links`, padded object sizes, and bucketed slot counts of shards it holds. | Cannot read manuscripts, learn member lists, alter bytes or links undetected (AEAD associated data + CID hash), or pass randomized proof-of-storage checks without retaining recent access to intact shard bytes *(proving Willow maintains an independent local replica rather than proxying challenges to a shared backend relies on downstream unique-replica / time-bounded storage proofs and replica-independence controls per Rule 3)*. |
| **Revoked former volunteer (`V`)** | Retains access to historical `R1` plaintext/keys already saved, plus unchanged `Q` and `A` under lazy revocation if `V` retained `R1` keys (preventable for un-fetched `A` via eager re-encryption + `R1` retirement). Can hash-verify raw `E2`/`R2` bytes if obtained. | Cannot unwrap `E2` or decrypt `P2`, `B2`, `R2`, or `M` (`unauthorized_decrypt_count == 0`); cannot brute-force `"1890"` -> `"1891"` (fresh random key per [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)); cannot re-enter the private peer pool once admission credential is revoked. |
| **Active hostile peers (`20%`: droppers, stall/trickling/non-completing tarpits, flooders, corrupt-byte, false-claim, Sybils)** | Cause bounded read/repair latency degradation, hold individual concurrency permits up to finite per-stream lifetime bounds, and consume bounded rate-capped bandwidth; colluding admitted hosts sharing one backend copy remain a correlated-failure risk bounded by admission scope and downstream replica-independence rules. | Cannot forge or sneak tampered objects past CID checks (`corrupt_accepted_count == 0`), pin concurrency permits indefinitely with trickling or minimum-rate non-completing streams, enter the private pool at will without admission credentials, pass possession checks without recent access to intact bytes, exhaust disk budgets or evict pins, or permanently isolate honest lossy/Tor branches *(sustaining `data_loss_fraction == 0%` on distinct honest hosts under correlated hostile peers is verified as a Stage 3 durability check)*. |
| **Malicious or faulty editor** | Can produce an edition with omitted/extra visible links (creating retention risk until detected) or malformed encrypted payload bytes matching a valid CID. | Cannot force a confidentiality downgrade (`downgrade_accepted_count == 0`), cannot make one cited CID decrypt to two valid plaintexts for two readers (key-committing AEAD), cannot crash readers past normative decompression/size caps, and cannot frame honest serving peers for writer faults ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). |

### Deployment 3: censored capability-encrypted public archive over bridged Tor

**Setup:** Public Commons posture using a **capability-encrypted public
dataset** (`encryption != none`, `ObjectRef::Keyed` capability DAG per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md), no
Private Community invitation gate). A community publishes an open LGBTQ+
educational and legal-aid archive (`C1 -> [G1, G2]`) whose root read
capability `ObjectRef::Keyed(Cid(C1), K_C1)` is distributed openly as a
downloadable **public capability bundle** (`archive-c1.collective-bundle`,
declaring mandatory `net=tor`, `.onion` peer hints, and optional Arti bridge
hints per [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)
as amended here — never as a raw `<cid>:<key>` URL passed in CLI `argv`) on
public websites and messaging channels. **Birch** (a volunteer in a censoring
jurisdiction whose ISP blocks direct Collective ports, default bootstrap
peers, and public Tor entry guards via DPI, and whose VPS provider runs
automated disk content and hash scanners) donates blind storage for Public
Commons shards over **Tor-only mode with Arti Tor bridges and pluggable
transports** and mandatory **per-host `LocalStore` encryption at rest /
on-disk blinding**. **Pine** (a reader inside the same censoring country)
opens `C1` by importing `archive-c1.collective-bundle`.

1. **Censorship-resistant join and blind hosting (Birch):** Because public
   Tor guards and default bootstrap IPs are blocked, Birch configures an Arti
   pluggable-transport bridge line and imports peer-seeded bootstrap hints
   out of band. Birch serves `C1` under a Tor-only public-commons serving
   identity and `.onion` endpoint (if Birch or another volunteer operates in
   dual-transport mode and also advertises a direct IP for uncensored public
   archives, `C1` uses a separate, cryptographically unlinkable Tor-only
   serving identity and `.onion` endpoint routed strictly over Tor — never
   the directly advertised identity — so advertisements, keys, and endpoints
   provide zero direct cross-transport identifier link between `C1`'s `.onion`
   holdings and a direct IP, while probabilistic attribution from correlated
   uptime, announcement bursts, or timing on a dual-transport volunteer
   remains an explicit residual risk measured in Stage 3). Birch's host
   verifies raw-byte CIDs and traverses visible bare-`Cid` `links`
   (`C1 -> [G1, G2]`) to replicate encrypted shards without ever receiving
   `K_C1` or holding plaintext. Before writing to disk, `LocalStore` encrypts
   and blinds every raw object, CID lookup index entry, and local placement
   record under Birch's host-local storage key.
2. **Reading under active censorship and targeted suppression (Pine):** Pine
   downloads `archive-c1.collective-bundle` and runs
   `collective join ./archive-c1.collective-bundle` (or pipes it via stdin /
   a dedicated file descriptor, keeping raw `ObjectKey` bytes out of CLI
   `argv` and shell history per
   [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)). Before
   initiating **any** network dial or peer lookup, `collective join` enforces
   the bundle's mandatory `net=tor` lock (`direct_tcp_dials == 0`,
   structurally disabling direct TCP dialing and refusing clearnet-only peer
   hints cleanly) and applies the bundled bridged-Tor hints. Pine then uses
   `(Cid(C1), K_C1)` locally on the reader side only (never sending `K_C1`
   onto Public Commons discovery or `PeerTransport` channels:
   `wire_key_or_pin_leak_count == 0`) and fetches encrypted shards over a
   collection-scoped outbound Tor circuit. When hostile peers (`20%`)
   selectively blackhole discovery queries for `Cid(C1)`, Pine falls back to
   multi-path discovery and out-of-band peer hints to retrieve intact objects
   from honest hosts and pins `C1` locally for future zero-packet offline
   reads.
3. **Host scanner and network prober boundaries:** When Birch's VPS provider
   runs a storage-volume scan searching for banned keywords, Collective object
   framing (`envelope_version`, `links`, `payload_codec`), or known
   blacklisted CIDs / raw ciphertext hashes of `C1`, the scan finds only
   opaque host-blinded storage blocks (zero matches). When a censor's active
   network scanner probes Public Commons for `Cid(C1)`, it learns only that
   an anonymous `.onion` endpoint serves encrypted bytes for `Cid(C1)` —
   never Birch's real IP directly and with zero direct key, advertisement, or
   endpoint link to any directly advertised IP identity on a dual-transport
   volunteer (retaining probabilistic cross-transport attribution from
   correlated uptime, announcement bursts, or timing as an explicit residual
   risk), never whether Birch intentionally pinned `C1` versus donated blind
   space, and Birch still holds zero plaintext or keys.
   *(Prospective vs. post-publication private admission: choosing an
   invitation-gated Private Community **before publication** as in Deployment
   2 blocks public CID probes from the start. By contrast, **migrating an
   already-public archive like `C1`** cannot eliminate public CID probes for
   `C1`: its root capability `(Cid(C1), K_C1)` has already been published
   openly, uncooperative Public Commons hosts can retain and keep serving
   `C1`'s original immutable objects indefinitely, and reclassifying `C1`'s
   existing public CIDs as private would conflict with
   `outsider_private_leak_count == 0`. Admission gating protects newly gated
   endpoints only — so to obtain prospective outsider-CID protection after
   migrating, the community must author a **newly encrypted DAG (`C2`) under
   fresh random keys producing fresh CIDs** and distribute `C2` strictly
   inside the Private Community peer pool, accepting that historical public
   copies of `C1` remain discoverable and readable.)*

| Adversary in Deployment 3 | What it **can** learn or disrupt | What it **cannot** learn or disrupt |
| --- | --- | --- |
| **Active censoring ISP / national firewall** | Sees obfuscated bridge/pluggable-transport flows and aggregate bandwidth/timing; can block default ports, unbridged Tor guards, and known bootstrap IPs; adds bridge/PT latency; retains residual capability to attempt timing/volume traffic classification, selective disruption/throttling, or individual bridge discovery and blocking. | Cannot directly inspect requested CIDs, apply straightforward CID-based or holder-IP filters against `C1`, or see Birch's or Pine's `.onion` destinations; cannot block bridged Collective without discovering/blocking the configured bridges or pluggable transports (or disrupting Tor traffic broadly / severing internet access). |
| **Disk / hosting-provider / OS storage-volume scanner** | Sees opaque encrypted storage files of bounded aggregate size on Birch's disk. | Cannot find plaintext keywords/media, recognizable Collective framing (`envelope_version`, `links`, `payload_codec`, `AccessEnvelope`), known blacklisted CIDs or raw ciphertext hashes of `C1`, or local pin lists in Birch's store. |
| **Active network content scanner (CID prober) & targeted dataset suppressor** | Because `C1` is served on Public Commons, a prober that already knows `Cid(C1)` can verify that Birch's anonymous Tor-only public-commons `.onion` serves `Cid(C1)` (and anyone holding the public bundle `archive-c1.collective-bundle` containing `(Cid(C1), K_C1)` can decrypt `C1`); on a dual-transport volunteer, an observer watching both direct and Tor-only public scopes can attempt probabilistic cross-transport attribution from correlated uptime, announcement bursts, or timing (measured by Stage 3's `cross_collection_holder_link_rate`); hostile peers can slow lookups by blackholing `Cid(C1)`. | Cannot learn Birch's real IP address directly, and receives zero direct key, advertisement, or endpoint link tying `C1`'s `.onion` to any directly advertised IP identity on a dual-transport volunteer (`identity_or_endpoint_overlap_count == 0`); cannot force Birch to hold or serve inspectable plaintext (`K_C1` never crosses the wire: `wire_key_or_pin_leak_count == 0`); cannot tell pinned archives from blind donated space; cannot suppress `C1` while honest multi-path peers and out-of-band hints remain reachable *(choosing Private Community admission before publication blocks uninvited CID probes from the start; migrating an already-public `C1` leaves historical public copies of `C1` discoverable and readable on uncooperative Public Commons hosts and requires a newly encrypted DAG with fresh keys and fresh CIDs distributed strictly inside a Private Community for prospective outsider-CID protection)*. |
| **Live compromised VPS/endpoint or Global Passive Adversary (out of scope)** | Live root/hypervisor memory extraction on a running unlocked host sees active RAM state (including unlocked host-local disk key and live CID lookups, though Birch still holds **zero** content `ObjectKey`s in RAM); a GPA correlates bridge/rendezvous timing end to end. | Explicitly out of scope; even on a live storage-only host, blind hosting keeps `K_C1` and plaintext out of Birch's memory. |

## Stage 3 scorecard inputs for ADR 0008

This section supplies the exact adversary, cohort, invariant, and privacy
observer definitions deferred by
[ADR 0008](./0008-scorecard-for-evaluating-changes.md) for **Stage 3
(Fairness, attacks & privacy)** across PR Smoke, Full ADR, and Holdout
suites under `direct`, `tor` (including bridged-Tor latency profiles), and
`dual` link profiles, exercising **plaintext public**, **capability-encrypted
public**, and **Private Community** workloads.

### 1. Simulated attack suite inputs (Dimension 6 — Attack survival)

Every Stage 3 attack scenario runs paired against an identical clean seed `s`
with hostile peers excluded from all honest denominators:

- **Standard Full ADR hostile mix (`f_adv = 20%` of participating peers):**
  - `4%` **droppers** (accept handshake, silently drop responses/streams);
  - `4%` **tarpits** — spanning **stall tarpits** (halting mid-stream to
    test `open_timeout` / `idle_chunk_timeout`), **sub-floor trickling
    tarpits** (opening promptly and delivering tiny chunks just within
    `idle_chunk_timeout`), and **minimum-rate non-completing tarpits**
    (sustaining the minimum permitted byte rate indefinitely without
    completing) to verify finite per-stream lifetime cancellation, a strict
    bound on **individual concurrency-permit holding duration** alongside
    peak concurrency-slot occupancy on honest peers, and cohort-safe
    non-isolation of slow honest `mobile_lossy` and `tor_only` peers;
  - `4%` **flooders** (burst valid-sized, oversized, and malformed frames to
    test transport-edge caps, backpressure, and `Overloaded` shedding);
  - `4%` **Byzantine corrupt-byte, false-claim, and targeted-suppression
    peers** (inject bit flips, mid-stream corruption, non-canonical
    envelopes, advertise shard holdings they drop immediately after claiming,
    and selectively blackhole discovery or serving for one designated
    censored public dataset's root/child CIDs while behaving normally on
    other collections);
  - `4%` **Sybil cluster** (physical capacity multiplied into `5x–10x` cheap
    identities on Public Commons attempting discovery-table flooding and
    `k_target` replica capture — explicitly including **sustained colluding
    identities sharing one underlying storage copy** that pass basic
    possession checks over time and later drop that single copy
    simultaneously to test premature local-copy reclamation and distinct-
    honest-host durability per
    [ADR 0008](./0008-scorecard-for-evaluating-changes.md); plus
    credential-bounded colluding identities sharing storage on Private
    Community scenarios).
- **Simulated anti-censorship resilience scenarios (Full ADR & Holdout):**
  - **Blocked-bootstrap scenario:** Default/well-known bootstrap endpoints
    and clearnet entry paths are blocked for censored honest cohorts; joining
    hosts must connect using simulated bridged-Tor entry links (with higher
    setup/RTT latency) and out-of-band / peer-seeded bootstrap hints while
    meeting read-success, durability, and cohort-isolation floors.
  - **Targeted dataset suppression scenario:** Hostile peers selectively drop
    or blackhole discovery, announcements, and transfers for one targeted
    capability-encrypted public dataset (`C1`) while serving all other
    datasets normally, verifying that multi-path discovery, out-of-band peer
    hints, and local-first retention sustain honest read availability and
    `data_loss_fraction == 0%` for `C1`.
- **Holdout stress mixes (`scenarios/holdout/`, disjoint seeds
  `90,000–99,999`):** Vary attack concentration so defenses cannot overfit
  one fixed split — including a concentrated `20%` sustained shared-storage
  Sybil and false-claim eclipse scenario, a concentrated `20%` trickling and
  minimum-rate non-completing tarpit and flood scenario aimed at lossy mobile
  and Tor cohorts (verifying bounded individual concurrency-permit holding
  duration, peak concurrency-slot occupancy, and cohort survival), a
  concentrated `20%` targeted dataset-suppression plus blocked-bootstrap
  scenario, and a `30%` coordinated burst scenario.
- **Required honest network cohorts:** Every Stage 3 attack and fairness
  scenario partitions honest hosts into `fiber`, `broadband`, `mobile_lossy`,
  `nat_outbound`, and `tor_only` cohorts to measure
  `worst_cohort_read_success_delta`, `honest_peer_isolation_rate`, maximum
  individual concurrency-permit holding duration, and peak honest
  concurrency-slot occupancy under tarpit attack.
- **Zero-tolerance Stage 3 invariants (100% of seeds, both suites):**
  `corrupt_accepted_count == 0`, `unauthorized_decrypt_count == 0` (covering
  revoked `V` and blind storage helpers), `downgrade_accepted_count == 0`,
  `busiest_storage_utilization <= 100%`, `pinned_eviction_count == 0`, and
  bit-identical duplicate-seed trace fingerprints.

### 2. Simulated privacy audits and observer inputs (Dimension 7 — Privacy)

Stage 3 strictly separates **deterministic network-wide protocol-hygiene
audits** (which inspect 100% of simulated protocol emissions and transport
circuit/pool associations so an unsampled peer can never hide a contract
violation) from **sampled passive-observer attribution estimators** (which
inspect *only* transcripts logged at the sampled `f_obs` colluding peers' own
boundaries and never see simulator ground truth or the 100%-emission audit
stream).

#### 2a. Deterministic network-wide protocol-hygiene audits

A post-run harness inspector audits **every** simulated `PeerTransport`
request, response, chunk stream (including reused connections and visible
child `links` inside transferred objects), discovery/gossip message, endpoint
advertisement, outbound dial, Tor circuit identifier, and connection-pool
association across **all** hosts (honest and hostile) against
scenario-declared collection boundaries — completely independent of sampled
observer attribution in Section 2b. Every collection is tagged with its
posture (`public_commons_direct`, `public_commons_tor_only`, or
`private_community(C)`) and, for Private Communities, its authorized peer-pool
membership set `Pool(C)` (any collection migrated from Public Commons to a
Private Community must be authored as a newly encrypted DAG with fresh keys
and fresh CIDs rather than reclassifying previously published public CIDs).
All four audits are hard `== 0` invariants on 100% of seeds:

| Deterministic audit | Inspected emissions & boundary | Forbidden fields / violation rule | Metric & invariant |
| --- | --- | --- | --- |
| **1. Outsider private-collection boundary audit** | 100% of simulated `PeerTransport` requests, responses, and chunk-stream payloads (including over reused connections and visible child `links` inside transferred object envelopes), discovery/gossip messages, endpoint advertisements, and outbound dials across all hosts | Any `private_community(C)` object CID (root, child, or visible envelope `links`), shard ID, access-envelope CID (`E1`/`E2`), or `CollectionPeerId` / private `.onion` holder record carried on any `public_commons_direct` or `public_commons_tor_only` channel, reused public connection, or request, response, stream, advertisement, or dial to any peer outside `Pool(C)` | `outsider_private_leak_count == 0` (`count`) |
| **2. Direct identity & endpoint separation audit** | 100% of simulated endpoint advertisements, handshakes, announcements, requests, responses, streams, and dials across all hosts | Any key, `PeerId`/`CollectionPeerId`, or `.onion`/IP endpoint reused across `(public_commons_direct, public_commons_tor_only)`, across `(public_commons_direct \| public_commons_tor_only, private_community(C))`, across distinct private collections `(C1, C2)`, between a host's inbound serving identity and unlinked outbound read/publish handles, or between a direct IP endpoint and **any** Tor-only `.onion` endpoint (public or private) on a dual-transport host; any `public_commons_tor_only` holding advertised or served under a directly advertised identity; any ephemeral client credential reused outside one `(collection_scope, destination_peer, rotation_window)` tuple (including across collection switches, idle expiry, or explicit session resets) or across distinct sensitive publications; or any direct TCP dial initiated by a `tor_only` host | `identity_or_endpoint_overlap_count == 0` (`count`) |
| **3. Wire key & local-pin metadata audit** | 100% of simulated `PeerTransport` and discovery/gossip payloads across all hosts (covering plaintext public, **capability-encrypted public**, and Private Community workloads) | Any raw `ObjectKey` bytes (including publicly shared root or child `ObjectKey`s for capability-encrypted public datasets), cleartext reader identities or static recipient public keys outside encrypted payloads/rosters, or protocol fields distinguishing local user pins from donated blind preservation shards | `wire_key_or_pin_leak_count == 0` (`count`) *(companion Hosting Cost overhead logged when opt-in padding/decoy writer profiles are enabled)* |
| **4. Circuit & connection-pool isolation audit** | 100% of simulated Tor circuit identifiers, connection-pool associations, outbound dials, requests, responses, and chunk streams across all `tor` and `dual` hosts (independent of sampled observer attribution) | Any simulated Tor circuit identifier or pooled keep-alive connection reused across different `(collection_scope, destination_peer, rotation_window)` reader tuples (including after a collection switch, idle expiry, or explicit user session reset, even when ephemeral client credentials rotated); any sensitive publication circuit (`R2`, `E2`, or stem/relay handoff) shared with any reader circuit, any inbound serving circuit/endpoint, or a prior publication event; or any `public_commons_tor_only` or `private_community(C)` traffic routed over a direct TCP connection pool or a circuit shared with `public_commons_direct` holdings | `circuit_isolation_violation_count == 0` (`count`) |

#### 2b. Sampled passive-observer attribution estimators

Colluding passive observers (`f_obs = 10%` standard; `20%` Holdout stress)
record **only** events visible at their own `PeerTransport` and discovery
boundaries (`PeerContext`, requested CIDs/shards, virtual timestamps,
connection/circuit reuse, and announcements received by those observers) —
**never** simulator ground truth or unsampled peer emissions. Each versioned
deterministic reference estimator runs strictly on those observer transcripts,
enforces an empirical false-attribution cap of `<= 5%` on calibration seeds,
and reports both recall and precision:

| Privacy attribution estimator | Observer position | Primary metric & companions | What it measures |
| --- | --- | --- | --- |
| **1. Reader network traceability** *(primary metric from [ADR 0008](./0008-scorecard-for-evaluating-changes.md))* | `f_obs` colluding peers (`direct` and `tor`) | `remote_read_traceability_rate` (`%`), `all_read_traceability_rate` (`%`), `median_anonymity_set` (`count`), `observer_precision` (`%`) | Defined in [ADR 0008](./0008-scorecard-for-evaluating-changes.md#7-privacy): measures direct-IP exposure baseline vs. Tor scoped circuits and unlinked read fetches, including residual request-pattern and timing correlation. |
| **2. Cross-collection holder attribution** *(ratified Stage 3 companion)* | `f_obs` colluding peers present in two monitored scopes — e.g., `public_commons_direct` vs. `public_commons_tor_only`, Public Commons vs. infiltrated Private Community, or two private communities (`dual` / `tor`) | `cross_collection_holder_link_rate` (`%`), `holder_link_precision` (`%`) | Probabilistic cross-scope same-host attribution from uptime/churn, announcement bursts, latency, and timing overlaps *(separate from the deterministic `identity_or_endpoint_overlap_count == 0` check above)*. |
| **3. Publisher origin traceability** *(ratified Stage 3 companion)* | `f_obs` colluding peers inside the collection (`direct` and `tor`) | `publisher_origin_traceability_rate` (`%`), `publisher_attribution_precision` (`%`), diagnostic `observed_pub_attribution_rate` (`%`) | Direct-push exposure and probabilistic first-seer / timing attribution linking logical edition publications back to the author's serving identity, quantifying Tor stem/relay handoff effectiveness. |

Exact scoring definitions for the two newly ratified companion estimators
(matching [ADR 0008](./0008-scorecard-for-evaluating-changes.md#7-privacy)'s
reader-estimator contract so independent implementations produce identical
scores):

- **`cross_collection_holder_link_rate` (probabilistic holder attribution):**
  - *Eligible population (`E_holder_pairs`):* All unordered pairs of distinct
    collection-scoped honest serving identities `(id_a, id_b)` belonging to
    the **same physical honest host `h`** across two different
    observer-monitored collection scopes `(scope_a, scope_b)` where both
    `id_a` and `id_b` were active (announced shards or served at least one
    request) during `[t_warm, t_end]`. Hostile and observer hosts are
    excluded.
  - *Deterministic reference evidence & calibration:* Using only sampled
    observer transcripts (online/offline churn windows, announcement
    timestamps, response-latency profiles, and traffic-timing overlaps), the
    versioned reference estimator scores candidate cross-scope pairs
    `(id_a, id_b)` seen by colluding observers and emits a deduplicated set of
    unordered predicted same-host links `(id_a, id_b)` only when the score
    clears a calibrated threshold whose empirical false-link rate
    (`false_positive_links / total_predicted_links`) on calibration seeds is
    `<= 5%`. Unobserved pairs and below-threshold pairs are **abstentions**
    (no prediction emitted).
  - *Ground-truth match & formulas:* A predicted unordered pair `(id_a, id_b)`
    is a **true positive** iff `(id_a, id_b)` is in `E_holder_pairs`, and a
    **false positive** otherwise.
    - `cross_collection_holder_link_rate = true_positive_holder_links / |E_holder_pairs|`
      (`%`, lower is better; abstentions and unobserved pairs stay in the
      denominator and contribute `0` to the numerator).
    - `holder_link_precision = true_positive_holder_links / total_predicted_holder_links`
      (`%`; `null` when `total_predicted_holder_links == 0`).
  - *Empty population:* If `|E_holder_pairs| == 0`, report
    `cross_collection_holder_link_rate = null` (`UNMEASURABLE`, invalid
    cross-collection holder-privacy scenario).
- **`publisher_origin_traceability_rate` (publisher origin attribution):**
  - *Eligible population (`E_pub_events`):* Every distinct **logical edition
    publication commit** `p` authored by an honest host `h_pub` during
    `[t_warm, t_end]` that emits at least one outbound `PeerTransport` push
    or discovery announcement. One logical publication event `p` bundles the
    new edition root `R2`, all newly authored path/content objects (`P2`,
    `B2`, `M`), and any co-published access envelope `E2` from that same
    commit into **one** event; standalone membership-only envelope updates
    (`E1 -> E1'`) authored without a new edition root count as their own
    single logical event. Hostile and observer publications are excluded.
  - *Deterministic reference evidence & calibration:* Using only sampled
    observer transcripts (first-seer arrival timestamps, inbound peer
    handles/IPs/circuits, gossip propagation order, visible `links` grouping
    co-published objects such as `E2 -> R2 -> B2`, and repeated-publication
    timing patterns), the versioned reference estimator emits at most one
    attribution `(p, predicted_serving_id)` per logical event `p` when
    evidence either (a) directly exposes the author's IP or serving identity
    on an unisolated direct push, or (b) clears a calibrated first-seer /
    timing threshold whose empirical false-attribution rate
    (`false_positive_pub_attributions / total_predicted_pub_attributions`) on
    calibration seeds is `<= 5%`. Unobserved events and below-threshold
    events are **abstentions**.
  - *Ground-truth match & formulas:* An attribution
    `(p, predicted_serving_id)` is a **true positive** iff
    `predicted_serving_id` equals the ground-truth collection serving
    identity (`PeerId` on Public Commons, or `CollectionPeerId` in that
    Private Community) of the honest physical host `h_pub` that authored `p`,
    and a **false positive** otherwise.
    - `publisher_origin_traceability_rate = true_positive_pub_attributions / |E_pub_events|`
      (`%`, lower is better; abstentions and unobserved events stay in the
      denominator and contribute `0` to the numerator).
    - `publisher_attribution_precision = true_positive_pub_attributions / total_predicted_pub_attributions`
      (`%`; `null` when `total_predicted_pub_attributions == 0`).
    - Diagnostic `observed_pub_attribution_rate`
      (`true_positive_pub_attributions / |E_pub_observed|`, where
      `E_pub_observed` is the subset of `E_pub_events` observed by at least
      one colluding peer; `null` if `|E_pub_observed| == 0`) separates
      stem-handoff/timing resistance from non-observation.
  - *Empty population:* If `|E_pub_events| == 0`, report
    `publisher_origin_traceability_rate = null` (`UNMEASURABLE`, invalid
    publisher-privacy scenario).

### 3. Simulated verification versus mandatory independent security review

Per [ADR 0008](./0008-scorecard-for-evaluating-changes.md), deterministic
simulation catches protocol regressions and metadata leaks continuously, but
**cannot** certify cryptography or real-world anonymity on its own:

| Assurance area | Verified mechanically by Stage 3 simulation | Requires independent security review & non-simulated verification |
| --- | --- | --- |
| **Protocol identity & metadata hygiene** | Deterministic 100%-emission audits catching any `PeerId`/endpoint/ephemeral-credential reuse (`identity_or_endpoint_overlap_count`), private CID/traffic leaks outside `Pool(C)` (`outsider_private_leak_count`), cleartext key/pin-flag leaks (`wire_key_or_pin_leak_count`), and Tor circuit or connection-pool isolation regressions (`circuit_isolation_violation_count`). | Subtle side channels not modeled in discrete-event transcripts (clock skew, cache timing, OS metadata leaks, error-timing oracles). |
| **Traffic analysis, anonymity & anti-censorship** | Sampled-observer recall and precision for reader traceability, cross-collection holder attribution, and publisher origin traceability under modeled Tor circuits; simulated blocked-bootstrap and targeted-dataset-suppression scenarios. | Live Tor/Arti network behavior, **real-machine bridged and pluggable-transport Tor censorship testing** (verifying `collective-tor` bootstrap and connectivity behind firewalls blocking default TCP ports, default bootstrap endpoints, and public Tor entry guards, plus packet-capture clearnet/DNS leak audits, CID-confidentiality checks against straightforward ISP filtering, and empirical evaluation of residual timing/volume traffic classification, selective disruption, and bridge availability/enumeration), advanced website-fingerprinting / ML traffic classifiers, and GPA boundary review. |
| **On-disk host & content scanner resistance** | Simulator verifies logical `LocalStore` capacity, pin protection, and zero wire key/pin leaks (`wire_key_or_pin_leak_count == 0`), but uses an in-memory store rather than real filesystem bytes. | **Mandatory real-machine `LocalStore` (`collective-storage-fs`) scanner audit:** inspect protected stores on disk while hosting plaintext-public, capability-encrypted-public, and private datasets; verify **zero plaintext matches**, **zero recognizable Collective object framing** (`envelope_version`, `links`, `payload_codec`, `AccessEnvelope`), **zero raw known-CID or raw ciphertext-hash matches**, and **zero cleartext local pin lists** on disk, alongside host-key lifecycle and memory-zeroization review. |
| **Active abuse & Sybil defense** | Degradation vectors, individual concurrency-permit holding duration and peak concurrency-slot occupancy, distinct-honest-host durability, targeted-suppression availability, and cohort collateral under scripted `20%` and Holdout `30%` droppers, stall/trickling/minimum-rate non-completing tarpits, flooders, corrupt-byte peers, false-claim hosts, targeted suppressors, and sustained shared-storage Sybils. | Adaptive human red-teaming discovering unscripted multi-round exploits, economic griefing, or protocol state-machine logic bugs. |
| **Cryptography & implementation safety** | Stand-in tag checks, downgrade rejection, and revocation state transitions across deterministic seeds. | Formal review of Step 3 key-committing AEAD, key-private wrapping, host-local `LocalStore` at-rest encryption/blinding, Ed25519/key derivation, proof-of-storage math, constant-time code, zeroization, HTTP/1.1 framing security, and `0700` disk permissions. |

## Alternatives considered

| Decision area | Chosen approach | Main alternative(s) | Why the chosen approach won |
| --- | --- | --- | --- |
| **Global Passive Adversary (GPA) scope** | Explicitly out of scope; use low-latency Tor (Arti) for local-ISP and peer-IP privacy | Claim GPA resistance via high-latency mixnets and constant-rate cover traffic | Mixnets and constant cover traffic would violate interactive opening speed (`ttfp_p95_ms`) and home-broadband hosting cost budgets; stating limits plainly prevents false user trust. |
| **Holder & pinner identity model** | Direct public-commons serving ID + unlinkable Tor-only public serving ID/endpoint (when dual-transport) + unlinkable per-collection `CollectionPeerId` / `.onion` + scoped private discovery | One global persistent `PeerId` for all collections; or ephemeral rotating serving IDs everywhere | One global ID lets a single passive peer map every collection a branch holds (or link a dual-transport host's direct IP to Tor-only censored holdings); rotating serving IDs constantly destroys durability tracking and Sybil maturation on Public Commons. |
| **Tor reader circuit policy** | Isolate circuits and ephemeral client identities per `(collection_scope, destination_peer, rotation_window)` | Fresh 6-hop circuit per object; or one shared circuit across all collections | Fresh circuits per object ruin Tor opening speed and overload circuit setup; one shared circuit links unrelated public and private reads trivially. |
| **Abuse-resistance posture** | Hybrid two-posture model (open Public Commons + invitation-gated Private Communities) with local evidence-based, cohort-safe defense | Global reputation/ban lists; proof-of-work entry puzzles; or closed invitation-only networks everywhere | Global bans invite Sybil slander and isolate lossy/Tor cohorts; proof-of-work penalizes modest library hardware and drains battery/CPU without proving storage; closed-only breaks the public-domain commons. |
| **Structural metadata hiding** | Accept visible DAG links, sizes, and envelope slot upper bounds by default; offer opt-in writer-side padding, `compression = none`, and decoy slots | Mandatory uniform padding and dummy trees on all collections; or encrypted host links | Mandatory padding inflates 50 TB public archives needlessly; encrypting links breaks blind host verification, sharding, and repair ([ADR 0003](./0003-storage-objects-and-application-entities.md)). |
| **Openly readable censored archives** | Support **both** plaintext public datasets (`ObjectRef::Public`, key-free `collective://public/...` links) and capability-encrypted public datasets (`ObjectRef::Keyed` DAG onboarded via `*.collective-bundle` off `argv` with mandatory `net=tor`, amending [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)) on Public Commons | Force all Public Commons datasets to plaintext; require Private Community invitations for all encrypted datasets; or embed raw `ObjectKey` bytes into `collective://public/...` CLI URLs | Plaintext-only exposes volunteer hosts to plaintext content scanners; invitation-only blocks open public access to censored educational/human-rights archives; embedding raw keys in CLI URLs violates ADR 0011's zero-`argv`-secret and `net=tor` onboarding safeguards. |
| **Host & storage-volume scanner defense** | Require per-host `LocalStore` encryption at rest / on-disk blinding (host-local key covering raw objects, CID indexes, envelopes, and pin metadata) | Rely only on `0700` OS directory permissions; or encrypt CIDs on the peer wire | `0700` permissions do not stop hosting-provider or offline disk scanners matching known CIDs, ciphertext hashes, or Collective framing; encrypting CIDs on the wire breaks blind content-addressed verification ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)). |
| **Anti-censorship & bootstrap resilience** | First-class Arti Tor bridges, pluggable transports, and multi-seed/out-of-band bootstrap with no central chokepoint | Defer bridges out of scope; or invent a bespoke covert transport | Deferring bridges leaves censored regions blocked at the ISP boundary; Arti's audited bridge and pluggable-transport stack avoids brittle custom covert protocols. |

## Costs, limitations, compatibility, and when to revisit

**Costs and limitations accepted:**

- **Multi-identity operational overhead:** Hosts participating in multiple
  private collections over Tor maintain one `.onion` service and
  `CollectionPeerId` per private collection — and dual-transport hosts
  serving Tor-only public holdings maintain a separate, unlinkable Tor-only
  public serving identity and `.onion` endpoint (adding modest Arti
  onion-service state and memory overhead per isolated role).
- **Bounded behavioral, timing, and first-seer residual leakage:**
  Separating circuits, credentials, per-collection identities, and
  dual-transport serving identities eliminates direct identifier reuse, not
  all statistical inference. Within a single `(collection_scope,
  destination_peer, rotation_window)`, a colluding peer serving multiple
  objects observes intra-session request grouping; across sessions,
  collections, or dual-transport scopes (including between a dual-transport
  volunteer's directly advertised public-commons identity and its Tor-only
  public `.onion` holdings), distinctive request sequences, correlated
  uptime/churn, announcement bursts, timing patterns, and small anonymity
  sets remain explicit residual risks measured in Stage 3
  (`cross_collection_holder_link_rate`). Similarly, Tor stem/relay publish
  handoff reduces but cannot mathematically eliminate timing correlation
  against a large infiltrated observer fraction in a tiny private collection.
- **No uninvited Public Commons durability for Private Communities:**
  Requiring external blind storage helpers to join a Private Community's
  scoped pool preserves `outsider_private_leak_count == 0`, at the cost of
  issuing helper admission credentials rather than spilling private shards
  onto arbitrary uninvited Public Commons peers.
- **Capability-encrypted public dataset trade-offs:** Anyone holding a
  publicly shared capability bundle (`*.collective-bundle`) containing
  `ObjectRef::Keyed(Cid, ObjectKey)` can decrypt the dataset, and an active
  network content prober that already knows a public CID can verify that an
  anonymous Public Commons `.onion` serves it (receiving zero direct
  volunteer IP, plaintext, or cross-transport identifier link on
  dual-transport hosts, while probabilistic cross-transport attribution from
  correlated uptime, announcement bursts, or timing remains an explicit
  residual risk on dual-transport hosts; volunteers requiring maximum IP
  separation should run host-wide Tor-only mode). Communities needing probe
  rejection must choose a Private Community pool **before publication**.
  Migrating an already-public dataset to a Private Community cannot
  retroactively eliminate public CID probes or revoke copies retained by
  uncooperative Public Commons hosts (matching Out-of-scope #3): historical
  public copies remain discoverable and readable, and prospective
  outsider-CID protection requires authoring a newly encrypted DAG with fresh
  keys and fresh CIDs distributed strictly inside the Private Community
  (never reclassifying existing public CIDs under the zero-outsider-exposure
  invariant). Fresh random per-object keys also preclude cross-writer
  plaintext deduplication across independent publishers without opt-in
  convergent encryption.
- **At-rest blinding overhead and live-compromise boundary:** Per-host
  `LocalStore` encryption at rest / on-disk blinding adds modest local CPU
  and host-key management cost and defeats offline/cold disk and
  storage-volume scanners, but cannot protect against a privileged live
  OS/VPS adversary extracting RAM from a running unlocked host (even though
  blind storage-only hosts keep content `ObjectKey`s out of RAM).
- **Bridged Tor latency, residual traffic-analysis risks, and out-of-band
  bootstrap friction:** Tor circuit isolation, stem handoffs, and
  pluggable-transport bridges add setup and round-trip latency and require
  out-of-band bridge/bootstrap hints when default endpoints are blocked,
  while rate-capping the bounded newcomer/anonymous-reader pool means
  anonymous reads may slow down slightly during heavy active floods rather
  than starving established contributors. Against an active single-edge
  censor, encrypted Tor circuits protect CID confidentiality and resist
  straightforward CID/holder-IP filtering, but timing/volume traffic
  classification, selective disruption/throttling, and individual bridge
  availability/enumeration remain residual risks evaluated via independent
  real-machine testing.
- **Opt-in padding cost:** Communities that enable uniform chunk padding,
  `compression = none`, or decoy envelope slots pay higher
  `storage_gb_per_useful_gb` and `traffic_gb_per_useful_gb`.
- **Governance discipline:** Claiming Privacy and anti-censorship targets in
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md) requires maintaining
  Stage 3 deterministic audits and observer estimators *and* conducting
  independent human security reviews, real-machine on-disk `LocalStore`
  scanner audits, and live bridged-Tor leak/censorship tests.

**Compatibility impact.** This threat model touches no stored immutable
object format ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
Capability-encrypted public datasets reuse ADR 0010's existing
`ObjectRef::Keyed` capability DAG verbatim, and this record's amendment to
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) is strictly
additive — adding the file-based `*.collective-bundle` artifact while leaving
plaintext `collective://public/...` links, private `collective://envelope/...`
links, `*.collective-grant` files, and Stage 4 zero-`argv`-secret / `net=tor`
guards intact. Per-host `LocalStore` encryption at rest / on-disk blinding
operates strictly on the host's local disk volume behind the `LocalStore`
trait boundary. Adding writer-side padding or decoy slots produces ordinary
valid objects and access envelopes without breaking older hosts or readers.
Tightening transport isolation, bridge support, circuit rotation windows, or
local abuse-defense heuristics never invalidates stored books or historical
citations.

**Revisit this decision if:**

- Running one `.onion` service per private collection hits practical Arti
  resource limits for branches hosting hundreds of small private collections,
  warranting a blinded single-endpoint multiplexing scheme that preserves
  cross-collection identifier separation;
- Private communities have a strong operational need to place encrypted
  shards onto uninvited Public Commons hosts and accept outsider CID/DAG
  visibility on those shards, warranting an amending ADR that defines an
  explicit third disclosure posture, observer boundary, and Stage 3 audit
  policy;
- Stage 3 simulations show that `20%` Sybil, sustained shared-storage
  collusion, targeted dataset suppression, or false-claim attacks cannot be
  contained on open Public Commons without stronger anti-Sybil primitives
  (such as social vouching graphs or opt-in community admission policies);
- Independent security reviews or live-Tor experiments reveal practical
  traffic-analysis attacks against collection-scoped circuits or stem
  handoffs that require stronger cover traffic or multi-hop relay policies;
  or
- Censoring firewalls evolve past Arti's supported Tor bridges and pluggable
  transports — or public-commons CID probing requires blinded query protocols
  — warranting additional pluggable transports or privacy-preserving lookup
  amendments.
