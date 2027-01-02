# SlikSafe: Decentralized, end-to-end encrypted Dropbox alternative

- **Source URL:** [Show HN post (HN item 29637188)][hn-thread]; original
  product site [sliksafe.com][sliksafe-home], web app [app.sliksafe.com][app],
  downloads [sliksafe.com/downloads][downloads], whitepaper
  [sliksafe.com/whitepaper.pdf][whitepaper], and [Loom demo video][demo]
- **HN discussion:** [HN item 29637188][hn-thread] (summarized in
  [discussion.md](./discussion.md))
- **Article / HN discussion date:** December 21, 2021
- **Authors / Organization:** Arpit Agarwal (`arpitagarwal`) and Charvi Mittal
  (`charvimittal`), co-founders of Slik (SlikSafe)
- **Status note:** As of retrieval, `sliksafe.com` returns an HTTP 525 SSL
  handshake error (site unreachable). This summary synthesizes the Show HN
  announcement text alongside technical details confirmed by the co-founders
  and whitepaper reviewers in the launch thread.

## Overview

SlikSafe launched on Hacker News in December 2021 as a consumer-friendly,
end-to-end encrypted alternative to Dropbox backed by decentralized storage
networks. After a year of development, the founders aimed to pair everyday
cloud-drive convenience — automatic desktop backup, multi-device sync, full-text
search, and link or email sharing — with client-side encryption so Slik itself
could not read user files.

At launch, SlikSafe offered a web app and a macOS desktop client, with Windows
in beta for January 2022 and Linux, iOS, and Android planned for the first half
of 2022.

## Technical architecture and key claims

Combining the Show HN launch post with the founders' technical clarifications
in the [discussion thread](./discussion.md), SlikSafe's architecture worked as
follows:

- **Client-side encryption and key management.** Files and metadata were
  encrypted locally on the user's device using 256-bit AES-GCM before upload.
  Encryption keys remained on-device and in memory, protected by a
  user-controlled seed phrase not held by Slik. Users could log in without
  traditional passwords via Web3 wallets (MetaMask or Phantom), and the service
  advertised remote device wipe for lost or compromised devices.
- **Hybrid decentralized blob storage.** Encrypted files were fragmented into
  chunks and stored across two external networks: **Storj** (used like an S3
  replacement for low-latency upload/fetch and multi-region durability) and
  **IPFS / Filecoin** (cited for immutability, ransomware protection, and
  additional global redundancy). Slik acted as the billing intermediary,
  accepting credit cards (Stripe) or Solana (SOL) and converting payments to
  underlying storage providers.
- **Centralized metadata and sync compute (at launch).** Despite marketing
  SlikSafe as decentralized, the launch application relied on Google Firebase /
  Firestore to coordinate encrypted metadata, file-ID/hash synchronization, and
  multi-device state. The founders described this as an interim phase, stating
  plans to migrate metadata sync to a blockchain in H1 2022 and open-source the
  codebase later.
- **Encrypted client-side search.** Rather than running server-side searchable
  encryption, SlikSafe encrypted file metadata and search indices under the
  user's key. To search by filename or contents, the client downloaded the
  encrypted metadata/index bundle, decrypted it locally, resolved matching file
  IDs, and fetched the corresponding encrypted files from storage.
- **Multi-mode sharing.** Users could share files via three flows: email-based
  sharing (using public-key cryptography) and frictionless QR-code or
  private-link sharing (embedding or passing a symmetric sharing key).
- **Pricing model.** SlikSafe offered 2 GB free, subscription storage (e.g.,
  $4.99/month for 500 GB), and a one-time Solana option ("0.1 SOL for 10 GB
  lifetime storage", clarified during the thread as 10 years).

## Scope, limitations, and stated trade-offs

- **Closed-source and centralized control plane.** At launch, SlikSafe was
  closed source, served a mutable web application, and depended on Slik's
  Firebase backend and billing accounts. Users could not self-host the control
  plane, swap storage gateways independently, or audit the encryption
  implementation.
- **Thin cryptographic specification.** Readers inspecting the whitepaper noted
  missing details on asymmetric primitives, authenticated key exchange,
  post-compromise security, and an imprecise claim that files were stored
  directly on an unnamed "immutable blockchain."
- **Incomplete platform and sync parity.** Linux, Windows, iOS, and Android
  clients were not yet released at launch, and selective offline folder pinning
  (full Dropbox "Smart Sync" plus encrypted delta sync) remained on the roadmap.
- **Long-term service fragility.** The domain's subsequent HTTP 525 failure
  illustrates the practical risk commenters warned about: when a startup acts
  as the closed-source intermediary between users and decentralized storage,
  company shutdown still strands users unless local tooling and open formats
  work independently.

## Relevance to Collective

SlikSafe's launch — and its eventual disappearance — offers a pointed case
study for Collective's design ([project goals][readme]):

- **No hidden centralized control plane.** Calling an app "decentralized" while
  depending on a proprietary cloud backend (like Firestore) erodes trust and
  creates a single point of failure. Collective is built from the ground up as
  open-source, local-first peer software with published byte specifications so
  datasets remain readable and verifiable offline without any company remaining
  in business ([ADR 0001][adr-0001], [ADR 0004][adr-0004]).
- **Clear cryptographic boundaries and explicit key sharing.** SlikSafe's
  sharing whitepaper drew scrutiny over key transport and forward security.
  Collective specifies capability-bearing `ObjectRef` links, anonymous access
  envelopes, delegated grants, and forward-only revocation openly in its
  architecture ([ADR 0010][adr-0010]).
- **Tiered, on-demand local access without forcing full sync.** Commenters
  wanted Dropbox-style browsing of libraries larger than local disk capacity.
  Collective's Merkle DAG page verification and planned tiered file access
  support reading and verifying subsets of a collection on demand within a
  local storage budget ([ADR 0001][adr-0001], [ADR 0002][adr-0002],
  [ADR 0011][adr-0011]).
- **Honest privacy semantics around immutable storage.** Because immutable
  content-addressed copies on public peers cannot be reliably erased,
  Collective explicitly distinguishes Public Commons from Private Community
  pools and avoids promising guaranteed global deletion ([ADR 0012][adr-0012]).

[hn-thread]: https://news.ycombinator.com/item?id=29637188
[sliksafe-home]: https://www.sliksafe.com
[app]: https://app.sliksafe.com
[downloads]: https://sliksafe.com/downloads
[whitepaper]: https://sliksafe.com/whitepaper.pdf
[demo]: https://www.loom.com/share/abe133c4ce874655a952a30601e99408
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
