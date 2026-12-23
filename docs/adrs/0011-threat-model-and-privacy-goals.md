---
title: Threat model and privacy goals
description: Who Collective protects, from whom, what observers may learn across four privacy surfaces, and how abuse resistance coexists with privacy.
author: Collective contributors
ms.date: 2026-12-23
ms.topic: reference
keywords:
  - adr
  - threat-model
  - privacy
  - security
  - tor
  - abuse-resistance
estimated_reading_time: 24
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Protect Collective communities against realistic peer-to-peer, storage-host,
revoked-member, and local-network adversaries — while stating plainly what is
out of scope — through a **hybrid two-posture security model**, **layered
transport and identity isolation**, and **local, evidence-based abuse
defense**:

1. **Define explicit adversary boundaries so users are never misled.**
   Collective defends against six in-scope adversary classes: **colluding
   passive peers** (baseline `10%`), **active hostile peers** (baseline `20%`,
   spanning droppers, **tarpits** that trickle bytes to pin connection slots,
   flooders, corrupt-byte peers, false-claim hosts, and **Sybil clusters**
   where one attacker creates many cheap fake identities), **untrusted
   storage hosts**, **revoked former members**
   ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   **malicious or faulty publishers and editors**, and **single-edge local
   network or ISP observers** (protected in Tor-only mode, and shielded from
   cleartext wire contents once direct transport encryption lands in Step 3).
   Collective explicitly marks **global passive adversaries (GPAs)**
   (state-level internet-wide traffic correlation), **compromised endpoint
   devices**, **retroactive revocation**, **physical coercion**, and
   **unbridged state-wide Tor blocking** as **out of scope**.
2. **Use a hybrid two-posture model: open Public Commons and invitation-gated
   Private Communities.**
   - **Public Commons** (for example, public-domain library archives) allow
     open participation without manual invitations, using public shard
     discovery and resisting Sybils through local resource caps, reciprocal
     service priority, randomized **proof-of-storage challenges** (checks
     proving a peer has recent access to intact bytes of a claimed shard),
     and replica-independence controls rather than global ban lists.
   - **Private Communities** (for example, sensitive manuscript collections)
     confine discovery, shard announcements, and peer membership to an
     **invitation-only peer pool** admitted by a collection-scoped **network
     admission credential**. Admission credentials stay strictly separate from
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     read decryption keys (`ObjectKey`), so a community can invite trusted
     blind storage helpers into a private pool without granting read access.
3. **Protect all four privacy surfaces with explicit, non-contradictory
   rules.**
   - **Readers:** Local-first reads emit zero network traffic
     ([ADR 0001](./0001-decentralized-local-first-storage.md)). Direct mode
     protects content confidentiality (when encrypted) and wire privacy (with
     Step 3 transport encryption), not reader IP anonymity. Tor-only mode
     hides reader IPs and isolates outbound circuits and ephemeral client
     identities per `(collection_scope, destination_peer, rotation_window)` so
     reads reuse circuits within a session without reusing circuits,
     credentials, or inbound serving identities across unrelated collections
     or rotated sessions (retaining request-pattern, timing, and
     small-anonymity-set correlation as bounded residual risks).
   - **Holders and pinners:** Never tie all collections to one global
     persistent `PeerId`. Private collections use distinct, cryptographically
     unlinkable per-collection host pseudonyms (`CollectionPeerId`) and (over
     Tor) dedicated `.onion` endpoints, announcing shards and inviting blind
     storage helpers strictly inside the collection's scoped pool. Hosts never
     announce whether a retained shard is a user-pinned local preference or
     donated preservation space.
   - **Publishers and editors:** Keep content-edition signing keys strictly
     separate from network host identities. In Tor-only mode, publish new
     editions (`R2`, `E2`) over fresh isolated outbound circuits using a
     short **stem/relay handoff** (handing new objects to one or two random
     peers before wider gossip) with randomized jitter to blunt **first-seer**
     origin attribution (identifying an author simply because they announced
     an object first).
   - **Structural and access metadata:** Explicitly accept that raw-object
     holders see sorted visible `links`, exact ciphertext sizes,
     `payload_codec` headers, and upper-bound access-envelope slot counts
     ([ADR 0003](./0003-storage-objects-and-application-entities.md),
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     while supporting opt-in writer-side mitigations (uniform chunking,
     bucketed padding, `compression = none`, decoy envelope slots, and eager
     re-encryption) for high-sensitivity collections with zero host changes.
4. **Keep transport promises crisp and forbid cross-transport identity
   bridging.** Direct mode maximizes opening speed and simplicity while
   exposing peer IPs to contacted peers and destination IPs to local ISPs.
   Tor-only mode registers no direct TCP dialer in `TransportRouter`
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)), making
   accidental clearnet leaks structurally impossible. Dual-transport hosts
   must **never** advertise a direct IP endpoint and a private Tor `.onion`
   endpoint under the same host identity.
5. **Resolve anonymity versus abuse resistance locally and govern Stage 3
   with paired simulation plus independent security review.** Penalize
   provable protocol violations (`IntegrityMismatch`, `MalformedResponse`,
   failed proof-of-storage challenges, rate-limit floods) strictly and
   locally, while treating ambiguous transport failures (`Unreachable`,
   `TimedOut`, `Overloaded`) with soft, fast-decaying backoff so honest
   lossy-mobile, NAT-restricted, and Tor cohorts are never isolated. Partition
   serving capacity so established contributors earn priority while a bounded
   best-effort pool serves anonymous readers and newcomers, and enforce
   finite per-stream lifetime bounds (`max_stream_duration`, or a finite
   `max_total_bytes` cap paired with a minimum-progress floor) alongside open
   and idle deadlines so trickling or never-completing tarpits cannot pin
   slots indefinitely. Feed concrete
   20% active-attacker mixes, deterministic 100%-emission protocol-hygiene
   audits, and sampled 10% passive-observer attribution estimators into
   Stage 3 of [ADR 0008](./0008-scorecard-for-evaluating-changes.md), paired
   with mandatory independent human security reviews for cryptographic and
   unmodeled side-channel claims.

**Scope and exceptions.** This governs threat assumptions, privacy rules,
transport security promises, cohort-safe abuse-defense requirements, and
Stage 3 scorecard adversary/observer inputs across Collective's storage,
filesystem, versioning, networking, and simulation subsystems. No runtime
implementation is added by this record. Concrete bootstrap and invitation
protocols, cryptographic node-identity key formats, direct transport
encryption (TLS) handshakes, discovery/routing algorithms, fairness ledgers,
proof-of-storage constructions, and signed collection heads are separate
Step 2 and Step 3 decisions that must satisfy the rules set here.

Status: Accepted

## Problem and constraints

Collective enables ordinary communities — such as branch libraries sharing a
50 TB [library collection](../../README.md#vision) across public-domain books
and restricted local manuscripts — to preserve and evolve datasets without a
central coordinator
([ADR 0001](./0001-decentralized-local-first-storage.md)). Earlier records
settled core data and transport building blocks:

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

Without a settled threat model, three architectural tensions pull downstream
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

This record resolves those tensions before concrete networking, identity,
fairness, and proof-of-storage protocols are designed.

## Adversary catalog: in-scope versus out-of-scope

### In-scope adversaries

Collective's protocols, storage boundaries, and Stage 3 evaluations defend
explicitly against six adversary classes:

| Adversary class | Assumed capability & scale | Primary objectives | Core Collective defenses |
| --- | --- | --- | --- |
| **1. Colluding passive peers** | Control a configurable fraction of participating hosts (baseline `f_obs = 10%`; Holdout stress `20%`). Log everything arriving at their own `PeerTransport` and discovery boundaries (caller handles, requested CIDs, timestamps, circuit reuse, announcements, and raw objects they hold). Cannot inspect traffic between two honest peers or honest `LocalStore`s. | Trace which branch reads which titles; map which branches hold or pin sensitive collections; identify who published `R2`/`E2`; link a host across collections. | Local-first offline reads; Tor-only transport with collection-and-window-scoped circuit isolation; unlinked read fetches; per-collection pseudonyms and invitation-scoped private discovery; Tor stem/relay publish handoff. |
| **2. Active hostile peers** | Control a configurable fraction of peers (baseline `f_adv = 20%`). Run **droppers**, **tarpits** (stalling, trickling tiny chunks inside idle deadlines, or sustaining a minimum rate without completing to pin slots), **flooders**, **Byzantine corrupt-byte peers**, **false-claim hosts** (claiming to hold shards they discarded without access or proxying challenges to a shared copy), and **Sybil clusters** (creating many fake identities, including mature colluding identities sharing one storage copy). | Cause permanent data loss; stall or fail honest reads; saturate home uplinks; exhaust disk budgets; smuggle corrupt bytes; trigger false bans isolating honest lossy/NAT/Tor peers. | Mandatory raw-byte CID verification (`corrupt_accepted_count == 0`); strict local rate/byte/concurrency/storage caps; `open_timeout`, `idle_chunk_timeout`, and finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` + `min_bytes_per_window`); randomized proof-of-storage challenges, maturation, and replica-independence controls; fault separation protecting flaky honest cohorts. |
| **3. Untrusted storage hosts** | Hold raw shards of private collections (encrypted objects, visible `links`, `payload_codec` headers, and unencrypted `AccessEnvelope` objects `E1`, `E2`) with zero `ObjectKey` or reader private keys. May retain bytes indefinitely and collude with passive peers. | Read private plaintext; tamper with bytes or links undetected; learn reader identities from `E1`/`E2`; falsely claim durable retention while dropping shards. | Bare-`Cid` host boundary ([ADR 0003](./0003-storage-objects-and-application-entities.md)); key-committing **authenticated encryption with associated data (AEAD)** binding envelope + links + codec ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)); recipient-anonymous slots ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)); proof-of-storage checks and replica-independence rules. |
| **4. Revoked former members** | Previously held valid read access to `R1` (including `K_R1`, `K_B1`, `K_Q`, `K_A`, and epoch-1 secrets); may keep historical plaintexts/keys, continue operating a storage host receiving raw bytes of `R2`/`E2`, and mount low-entropy guess attacks (`"1890"` -> `"1891"`). | Decrypt post-revocation edits (`P2`, `B2`, `R2`), new manuscripts (`M`), or updated rosters; confirm guessed edits against ciphertexts. | Forward revocation omitting revoked keys from `E2`; fresh random per-object keys on all new/edited paths (or epoch-rotated convergence secrets); optional eager re-encryption of unchanged sensitive subtrees ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)). |
| **5. Malicious or faulty publishers & editors** | Hold valid write/delegation capability (or publish unauthenticated objects) and emit malformed envelopes, omitted/extra visible `links`, decompression bombs, confidentiality downgrades (`ObjectRef::Keyed` -> `encryption = none`), or equivocating multi-key ciphertexts. | Cause silent data loss on hosts; exhaust reader memory; trick readers into accepting plaintext as encrypted; make one cited CID decrypt to two editions for two readers. | Normative size/link/decompression caps ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)); hard rejection of confidentiality downgrades (`downgrade_accepted_count == 0`); key-committing AEAD; reader link-mismatch reporting ([ADR 0003](./0003-storage-objects-and-application-entities.md)); writer fault attribution (no false peer penalties). |
| **6. Single-edge local network / ISP observer** | Passively monitors packets leaving one participant's local ISP, campus network, or coffee-shop Wi-Fi (IPs, ports, packet sizes, timing). Does not monitor both ends of the internet simultaneously and cannot break Tor or **Transport Layer Security (TLS)**. | Learn which peer IPs a user contacts, which collections they access, or read wire payloads in transit. | Tor-only mode hides destination peer IPs and collection endpoints from the local ISP (ISP sees Tor traffic only). On direct links, Step 3 authenticated transport encryption (TLS) hides CIDs and payloads from the ISP, while peer IPs and coarse traffic volume remain visible. |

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
2. **Compromised endpoint devices:** Malware, rootkits, OS keyloggers, or
   physical seizure of an unlocked reader device gives an attacker direct
   access to decrypted plaintext, local `LocalStore` history, and reader
   private keys. Collective limits blast radius through per-device reader
   keys (enabling single-device revocation per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   redacted and zeroized `ObjectKey` handling, hardened `0700` state
   directories
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)), and
   keeping keys completely off storage-only hosts — but cannot protect an
   already-compromised endpoint.
3. **Retroactive revocation and uncooperative deletion:** As established in
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
   no protocol can erase plaintext or keys a former member saved while
   authorized, stop out-of-band copying, or force a hostile host to delete
   already-received historical ciphertext `R1`.
4. **Physical coercion and hardware side channels:** Coerced key disclosure,
   social engineering, and physical hardware attacks (electromagnetic, power,
   or microarchitectural probing beyond standard constant-time software
   cryptography in Step 3) are outside protocol scope.
5. **State-wide blocking of public Tor relays without bridges:** If a local
   network blocks all public Tor entry guards, Collective relies on
   user-configured Tor bridges or pluggable transports supported by Arti
   rather than designing a bespoke covert transport.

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
  Contacted peers never see the reader's IP, and the reader's ISP never sees
  which library peers or collections are accessed. To avoid both extremes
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
| **Per-collection unlinkable `CollectionPeerId` + scoped discovery (chosen)** | Stable public-commons serving ID supports durable public preservation and fairness | Zero leakage to public outsiders; private shards announced only inside the invitation-gated collection pool | Zero direct identity, key, or endpoint overlap across collections *(residual uptime/timing correlation remains measured in Stage 3)* | **Chosen** |

Three normative rules govern holders and pinners:

1. **Unlinkable per-collection host identities and endpoints:** A host
   serving public-domain collections uses a stable **public-commons serving
   identity** so peers can track storage durability and reciprocal service
   over time. For each private collection it participates in, the host
   generates an independent, cryptographically unlinkable
   **`CollectionPeerId`** — and in Tor mode, an independent v3 `.onion`
   service endpoint — sharing zero keys, signatures, or endpoint addresses
   with its public-commons identity or any other private collection.
   *(Cryptographic and endpoint separation eliminates direct identity overlap;
   probabilistic cross-collection correlation via correlated online/offline
   churn or traffic timing remains a residual risk measured in Stage 3.)*
2. **Never expose Private Community CIDs or shards on the Public Commons:**
   Root CIDs, child CIDs, shard identifiers, access envelopes (`E1`, `E2`),
   and holder records for a Private Community never enter Public Commons
   discovery, gossip, object transfers, or uninvited public-commons peers. Because
   [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) and
   [ADR 0003](./0003-storage-objects-and-application-entities.md) require
   every storage host to verify an object's real raw-byte CID and visible
   child `links`, blinding a lease tag cannot hide private CIDs or DAG
   structure from an external host. Therefore, any external blind storage
   helper assisting a Private Community **must** be admitted into the
   collection's scoped private peer pool using a helper-only network admission
   credential (zero `ObjectKey` read keys) — keeping uninvited Public Commons
   observers strictly at zero private-CID exposure (`outsider_private_leak_count
   == 0`). *(Supporting uninvited Public Commons placement for encrypted
   collections would require defining a separate explicitly opted-in third
   disclosure posture, observer boundary, and audit policy in a future
   amending ADR.)*
3. **Never advertise why a host keeps a shard:** Local user pins (keeping a
   specific sensitive manuscript offline per
   [ADR 0001](./0001-decentralized-local-first-storage.md)) stay strictly in
   host-local `LocalStore` records
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)). Peer
   announcements report only *which shards a host is willing to serve*,
   never a flag distinguishing "personally pinned" from "donated blind
   preservation space".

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

Applying padding and decoy slots trades away `storage_gb_per_useful_gb` and
`traffic_gb_per_useful_gb` for tighter metadata privacy, so they remain
**opt-in writer profiles** for high-sensitivity collections rather than
mandatory overhead on 50 TB public-domain archives.

### Direct mode versus Tor-only mode promises

| Security or privacy property | Direct mode (`direct` — Step 3 TLS-authenticated TCP) | Tor-only mode (`tor` — Arti onion services & circuits) |
| --- | --- | --- |
| **Content integrity (`corrupt_accepted_count == 0`)** | Guaranteed (raw-byte CID hash verified before parsing) | Guaranteed (identical core verification) |
| **Content confidentiality (private editions)** | Guaranteed via [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) AEAD + anonymous envelopes | Guaranteed via [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) AEAD + anonymous envelopes |
| **Local ISP cannot read CIDs or wire payloads** | Guaranteed once Step 3 direct link encryption (TLS) lands *(not on cleartext loopback test links)* | Guaranteed (all peer traffic encrypted through Tor) |
| **Local ISP cannot see contacted library peer IPs** | **Not protected** (ISP sees peer IPs and timing/volume) | **Protected** (ISP sees Tor guard traffic only) |
| **Contacted peers cannot see reader/holder IP** | **Not protected** (contacted peers see caller IP / NAT IP) | **Protected** (contacted peers see anonymous Tor circuits / `.onion` endpoints only) |
| **Cross-collection reader/holder identifier separation** | **Not protected** against colluding peers observing same IP | **Direct circuit/credential/identity separation enforced** via per-collection pseudonyms, separate `.onion` endpoints, and collection-scoped circuits *(request-pattern, uptime/timing, and small-anonymity-set correlation remain residual risks measured in Stage 3)* |
| **Publisher network-origin protection** | **Not protected** against contacted first-seer peers | **Mitigated** via isolated outbound circuits + stem/relay handoff (bounded residual timing risk) |
| **NAT-restricted inbound serving** | **Not supported** (outbound-only; bucketed separately in ADR 0008) | **Supported** (Arti onion services accept inbound connections behind NAT) |
| **Structural prevention of clearnet IP leaks** | N/A (direct TCP dialer active) | **Guaranteed** (`TransportRouter` registers no direct TCP dialer per [ADR 0006](./0006-transport-independent-service-interfaces.md)) |
| **Global Passive Adversary (GPA) resistance** | **Out of scope** | **Out of scope** |
| **Opening speed & latency posture** | Lowest latency (`ttfp_p95_ms`), best for public-domain speed | Higher setup & RTT latency, amortized by session-scoped circuit reuse |

**Dual-transport isolation invariant:** A branch running both direct TCP and
Tor (for example, serving public-domain books over fast direct fiber while
participating in a private manuscript collection over Tor) must **never**
advertise a direct IP endpoint and a private Tor `.onion` endpoint under the
same `PeerId`, and must route all traffic for Tor-only collections strictly
through the Tor backend. Violating this invariant immediately deanonymizes
the `.onion` endpoint to its direct IP.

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

### Two collection security postures

1. **Public Commons (open join):** Any branch may join, read, and contribute
   storage without manual administrator approval. Because identities are
   free to create, **no host trusts an unverified identity or self-reported
   shard claim**. Durability relies on verified, ongoing proof-of-storage
   challenges and maturation; serving bandwidth relies on strict local caps
   and local reciprocal priority.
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
     encrypted manuscripts while keeping zero read keys and keeping
     uninvited internet Sybils completely outside the peer pool.
   - Revoking a member's read access (`E2`) and revoking their network
     admission credential are independent operations (typically performed
     together when a volunteer departs, while keeping [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     cryptographic forward revocation decisive even if a former member still
     receives raw bytes).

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

### Requirements contract for downstream Step 2 ADRs

| Downstream Step 2 ADR | Mandatory rules inherited from this threat model |
| --- | --- |
| **Joining and membership** | Support both open-join **Public Commons** and invitation-gated **Private Communities**. Separate collection network admission credentials from [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) read keys so external blind storage helpers join the scoped private pool without decryption keys. Keep Public Commons Day-1 onboarding free of manual administrator approvals. |
| **Cryptographic node identity** | Support multiple cryptographically unlinkable identities per physical host: optional public-commons serving identity, distinct per-collection `CollectionPeerId` (and dedicated Tor `.onion`) per Private Community, and unlinked ephemeral outbound reader/publish identities (`identity_or_endpoint_overlap_count == 0`). Never reuse a node's transport `PeerId` key as a content-edition editor signing key. Forbid advertising direct IP and private `.onion` endpoints under one identity. Pair direct TCP identities with authenticated transport encryption (TLS) in Step 3. |
| **Discovery and routing** | Isolate Private Community announcements, object transfers, and visible child `links` strictly inside the collection's peer pool (`outsider_private_leak_count == 0` across 100% of simulated emissions) and require external blind helpers for private collections to join that pool rather than leaking private CIDs onto Public Commons. Never transmit a protocol flag separating user-pinned objects from donated blind shards (`wire_key_or_pin_leak_count == 0`). Enforce Sybil-resistant peer-table diversity that operates without client IPs on Tor. Support collection-and-window-scoped Tor circuit isolation and isolated-circuit stem/relay handoff for sensitive publishing (`circuit_isolation_violation_count == 0`). |
| **Fairness and resource management** | Use strictly local accounting (no global reputation consensus). Split serving bandwidth into an established/reciprocal pool plus a protected bounded newcomer/anonymous-reader pool. Include Tor-enabled NAT hosts as symmetric contributors. Enforce cohort-aware finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` paired with `min_bytes_per_window`) alongside `open_timeout` and `idle_chunk_timeout` so individual concurrency-permit holding durations stay strictly bounded, and use soft, fast-decaying backoff on `Unreachable`/`TimedOut`/`Overloaded` and lifetime/slow-progress cancellations so lossy mobile, NAT, and Tor cohorts stay within ADR 0008's fairness and isolation floors. |
| **Abuse resistance and proof of storage** | Distinguish hard provable faults (`IntegrityMismatch`, `MalformedResponse`, failed challenges, flood caps) from soft transport flakiness. Require finite per-stream lifetime bounds (`max_stream_duration`, or finite `max_total_bytes` paired with `min_bytes_per_window`) so neither sub-floor trickling nor minimum-rate never-completing tarpits can pin concurrency permits indefinitely inside `idle_chunk_timeout`. Distinguish **observed byte possession** (demonstrated by randomized proof-of-storage challenges and tenure) from **independent durable replicas** on distinct honest hosts ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)): require placement, proof-of-storage, and reclamation designs to address correlated/colluding identities sharing storage before counting claims toward `k_target` or authorizing local-copy reclamation, and verify resistance to false claims, shared-storage Sybils, and **eclipse attacks** (surrounding an honest host's peer connections with hostile identities to isolate it from honest peers) in Stage 3. |

## Walkthrough: two concrete library deployments

Both deployments use the familiar
[library collection](../../README.md#vision) entities from
[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0005](./0005-deterministic-simulated-network.md), and
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md):
edition `R1 -> [A, B1]`, town history `B1 -> [P1 ("1890"), Q]`, corrected
edition `R2 -> [A, B2, M]` with `B2 -> [P2 ("1891"), Q]`, and branches
**Oak**, **Cedar**, and **Pine** (behind NAT).

### Deployment 1: public-domain library collection over direct links and Tor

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

## Stage 3 scorecard inputs for ADR 0008

This section supplies the exact adversary, cohort, invariant, and privacy
observer definitions deferred by
[ADR 0008](./0008-scorecard-for-evaluating-changes.md) for **Stage 3
(Fairness, attacks & privacy)** across PR Smoke, Full ADR, and Holdout
suites under both `direct` and `tor` (plus `dual`) link profiles.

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
  - `4%` **Byzantine corrupt-byte and false-claim peers** (inject bit flips,
    mid-stream corruption, non-canonical envelopes, and advertise shard
    holdings they drop immediately after claiming);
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
- **Holdout stress mixes (`scenarios/holdout/`, disjoint seeds
  `90,000–99,999`):** Vary attack concentration so defenses cannot overfit
  one fixed split — including a concentrated `20%` sustained shared-storage
  Sybil and false-claim eclipse scenario, a concentrated `20%` trickling and
  minimum-rate non-completing tarpit and flood scenario aimed at lossy mobile
  and Tor cohorts (verifying bounded individual concurrency-permit holding
  duration, peak concurrency-slot occupancy, and cohort survival), and a
  `30%` coordinated burst scenario.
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
posture (`public_commons` or `private_community(C)`) and, for Private
Communities, its authorized peer-pool membership set `Pool(C)`. All four
audits are hard `== 0` invariants on 100% of seeds:

| Deterministic audit | Inspected emissions & boundary | Forbidden fields / violation rule | Metric & invariant |
| --- | --- | --- | --- |
| **1. Outsider private-collection boundary audit** | 100% of simulated `PeerTransport` requests, responses, and chunk-stream payloads (including over reused connections and visible child `links` inside transferred object envelopes), discovery/gossip messages, endpoint advertisements, and outbound dials across all hosts | Any `private_community(C)` object CID (root, child, or visible envelope `links`), shard ID, access-envelope CID (`E1`/`E2`), or `CollectionPeerId` / private `.onion` holder record carried on any `public_commons` channel, reused public connection, or request, response, stream, advertisement, or dial to any peer outside `Pool(C)` | `outsider_private_leak_count == 0` (`count`) |
| **2. Direct identity & endpoint separation audit** | 100% of simulated endpoint advertisements, handshakes, announcements, requests, responses, streams, and dials across all hosts | Any key, `PeerId`/`CollectionPeerId`, or `.onion`/IP endpoint reused across `(public_commons, private_community(C))`, across distinct private collections `(C1, C2)`, between a host's inbound serving identity and unlinked outbound read/publish handles, or between a direct IP and a private `.onion` on a dual-transport host; any ephemeral client credential reused outside one `(collection_scope, destination_peer, rotation_window)` tuple (including across collection switches, idle expiry, or explicit session resets) or across distinct sensitive publications; or any direct TCP dial initiated by a `tor_only` host | `identity_or_endpoint_overlap_count == 0` (`count`) |
| **3. Wire key & local-pin metadata audit** | 100% of simulated `PeerTransport` and discovery payloads across all hosts | Any raw `ObjectKey` bytes, cleartext reader identities or static recipient public keys outside encrypted payloads/rosters, or protocol fields distinguishing local user pins from donated blind preservation shards | `wire_key_or_pin_leak_count == 0` (`count`) *(companion Hosting Cost overhead logged when opt-in padding/decoy writer profiles are enabled)* |
| **4. Circuit & connection-pool isolation audit** | 100% of simulated Tor circuit identifiers, connection-pool associations, outbound dials, requests, responses, and chunk streams across all `tor` and `dual` hosts (independent of sampled observer attribution) | Any simulated Tor circuit identifier or pooled keep-alive connection reused across different `(collection_scope, destination_peer, rotation_window)` reader tuples (including after a collection switch, idle expiry, or explicit user session reset, even when ephemeral client credentials rotated); any sensitive publication circuit (`R2`, `E2`, or stem/relay handoff) shared with any reader circuit, any inbound serving circuit/endpoint, or a prior publication event; or any `private_community(C)` traffic routed over a `public_commons` circuit or direct connection pool | `circuit_isolation_violation_count == 0` (`count`) |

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
| **2. Cross-collection holder attribution** *(ratified Stage 3 companion)* | `f_obs` colluding peers present in two monitored scopes — e.g., Public Commons and infiltrated Private Community, or two private communities (`dual` / `tor`) | `cross_collection_holder_link_rate` (`%`), `holder_link_precision` (`%`) | Probabilistic cross-scope same-host attribution from uptime/churn, announcement bursts, latency, and timing overlaps *(separate from the deterministic `identity_or_endpoint_overlap_count == 0` check above)*. |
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
| **Traffic analysis & anonymity** | Sampled-observer recall and precision for reader traceability, cross-collection holder attribution, and publisher origin traceability under modeled Tor circuits. | Live Tor/Arti network behavior, packet-capture clearnet/DNS leak audits on real OSes, advanced website-fingerprinting / ML traffic classifiers, and GPA boundary review. |
| **Active abuse & Sybil defense** | Degradation vectors, individual concurrency-permit holding duration and peak concurrency-slot occupancy, distinct-honest-host durability, and cohort collateral under scripted `20%` and Holdout `30%` droppers, stall/trickling/minimum-rate non-completing tarpits, flooders, corrupt-byte peers, false-claim hosts, and sustained shared-storage Sybils. | Adaptive human red-teaming discovering unscripted multi-round exploits, economic griefing, or protocol state-machine logic bugs. |
| **Cryptography & implementation safety** | Stand-in tag checks, downgrade rejection, and revocation state transitions across deterministic seeds. | Formal review of Step 3 key-committing AEAD, key-private wrapping, Ed25519/key derivation, proof-of-storage math, constant-time code, zeroization, HTTP/1.1 framing security, and `0700` disk permissions. |

## Alternatives considered

| Decision area | Chosen approach | Main alternative(s) | Why the chosen approach won |
| --- | --- | --- | --- |
| **Global Passive Adversary (GPA) scope** | Explicitly out of scope; use low-latency Tor (Arti) for local-ISP and peer-IP privacy | Claim GPA resistance via high-latency mixnets and constant-rate cover traffic | Mixnets and constant cover traffic would violate interactive opening speed (`ttfp_p95_ms`) and home-broadband hosting cost budgets; stating limits plainly prevents false user trust. |
| **Holder & pinner identity model** | Public-commons serving ID + unlinkable per-collection `CollectionPeerId` / `.onion` + scoped private discovery | One global persistent `PeerId` for all collections; or ephemeral rotating serving IDs everywhere | One global ID lets a single passive peer map every collection a branch holds; rotating serving IDs constantly destroys durability tracking and Sybil maturation on Public Commons. |
| **Tor reader circuit policy** | Isolate circuits and ephemeral client identities per `(collection_scope, destination_peer, rotation_window)` | Fresh 6-hop circuit per object; or one shared circuit across all collections | Fresh circuits per object ruin Tor opening speed and overload circuit setup; one shared circuit links unrelated public and private reads trivially. |
| **Abuse-resistance posture** | Hybrid two-posture model (open Public Commons + invitation-gated Private Communities) with local evidence-based, cohort-safe defense | Global reputation/ban lists; proof-of-work entry puzzles; or closed invitation-only networks everywhere | Global bans invite Sybil slander and isolate lossy/Tor cohorts; proof-of-work penalizes modest library hardware and drains battery/CPU without proving storage; closed-only breaks the public-domain commons. |
| **Structural metadata hiding** | Accept visible DAG links, sizes, and envelope slot upper bounds by default; offer opt-in writer-side padding, `compression = none`, and decoy slots | Mandatory uniform padding and dummy trees on all collections; or encrypted host links | Mandatory padding inflates 50 TB public archives needlessly; encrypting links breaks blind host verification, sharding, and repair ([ADR 0003](./0003-storage-objects-and-application-entities.md)). |

## Costs, limitations, compatibility, and when to revisit

**Costs and limitations accepted:**

- **Multi-identity operational overhead:** Hosts participating in multiple
  private collections over Tor maintain one `.onion` service and
  `CollectionPeerId` per private collection (adding modest Arti onion-service
  state and memory overhead per active private collection).
- **Bounded behavioral, timing, and first-seer residual leakage:**
  Separating circuits, credentials, and per-collection identities eliminates
  direct identifier reuse, not all statistical inference. Within a single
  `(collection_scope, destination_peer, rotation_window)`, a colluding peer
  serving multiple objects observes intra-session request grouping; across
  sessions or collections, distinctive request sequences, uptime/churn
  overlap, timing patterns, and small anonymity sets remain residual risks
  measured in Stage 3. Similarly, Tor stem/relay publish handoff reduces but
  cannot mathematically eliminate timing correlation against a large
  infiltrated observer fraction in a tiny private collection.
- **No uninvited Public Commons durability for Private Communities:**
  Requiring external blind storage helpers to join a Private Community's
  scoped pool preserves `outsider_private_leak_count == 0`, at the cost of
  issuing helper admission credentials rather than spilling private shards
  onto arbitrary uninvited Public Commons peers.
- **Slower Tor latency and newcomer rate limits:** Tor circuit isolation and
  stem handoffs trade extra round trips for identifier separation, while
  rate-capping the bounded newcomer/anonymous-reader pool means anonymous
  reads may slow down slightly during heavy active floods rather than
  starving established contributors.
- **Opt-in padding cost:** Communities that enable uniform chunk padding,
  `compression = none`, or decoy envelope slots pay higher
  `storage_gb_per_useful_gb` and `traffic_gb_per_useful_gb`.
- **Governance discipline:** Claiming Privacy targets in
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md) requires maintaining
  Stage 3 deterministic audits and observer estimators *and* conducting
  independent human security reviews and real-machine leak audits.

**Compatibility impact.** This threat model touches no stored immutable
object format ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). Adding
writer-side padding or decoy slots produces ordinary valid objects and access
envelopes without breaking older hosts or readers. Tightening transport
isolation, circuit rotation windows, or local abuse-defense heuristics never
invalidates stored books or historical citations.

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
  collusion, or false-claim attacks cannot be contained on open Public
  Commons without stronger anti-Sybil primitives (such as social vouching
  graphs or opt-in community admission policies);
- Independent security reviews or live-Tor experiments reveal practical
  traffic-analysis attacks against collection-scoped circuits or stem
  handoffs that require stronger cover traffic or multi-hop relay policies;
  or
- Real-world deployments require defending against state-wide Tor blocking
  out of the box, warranting first-class bridge and pluggable-transport
  integration in `collective-tor`.
