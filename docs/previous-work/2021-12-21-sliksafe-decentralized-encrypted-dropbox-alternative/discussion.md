# SlikSafe Hacker News feedback summary

Summary of the Hacker News discussion on the Show HN launch of
[SlikSafe][hn-thread] (summarized in [article.md](./article.md); posted
December 21, 2021 by co-founder `arpitagarwal`; 284 points and 180 fetched
comments across 50 top-level threads, with active responses from both
co-founders, `arpitagarwal` and `charvimittal`).

## Context

SlikSafe pitched itself as a decentralized, end-to-end encrypted Dropbox
alternative combining client-side AES-256-GCM encryption, encrypted search,
passwordless wallet login, and storage on Storj and IPFS/Filecoin. Because the
launch shipped a closed-source web and macOS client coordinated through Google
Firebase/Firestore, the thread became a sharp reality check on what technical
users expect before trusting a product claiming to be both "decentralized" and
"zero-knowledge."

## What people want

- **True Dropbox-grade UX with end-to-end encryption.** Commenters welcomed the
  goal of a polished, consumer-friendly encrypted drive — particularly users
  looking for a successor to Keybase after Zoom's acquihire (`Arubis`), small
  businesses unable to let Dropbox decrypt files (`gregwebs`), and people who
  liked the clean demo and onboarding video (`daqhris`, `rdbell`, `applgo443`).
- **On-demand ("smart") sync and delta sync across every OS.** Power users
  (`akvadrako`, `howdydoo`, `adiM`, `mNovak`) named three concrete must-haves
  for a real Dropbox replacement: native Linux, Android, and iOS clients;
  transparent on-demand browsing for libraries larger than phone/laptop disks
  (the main gap users hit with Syncthing); and chunk-level delta sync so small
  edits to multi-gigabyte encrypted files do not trigger full re-uploads.
- **Open source, self-hostability, and interchangeable backends.** Multiple
  commenters (`gtsop`, `beedrillzzzzz`, `purpleidea`, `mmastrac`) set a clear
  bar for trusting "decentralized" software: libre source code, reproducible or
  signed client binaries, the ability to self-host the entire stack, and the
  freedom to swap gateways or pay storage nodes directly so users stay
  independent if the company disappears.
- **Clear account recovery and immutable version history.** Users asked what
  happens when private keys are lost (`pharmakom`, `olah_1`) and noted that
  for ransomware defense, private immutable version history is far more useful
  than publishing encrypted blobs to public IPFS (`gregwebs`).
- **Normal fiat pricing and transparent rates.** Even supporters (`pketh`,
  `sirmike_`, `ketzu`) strongly preferred paying in regular currency over
  crypto tokens and wanted public pricing tables up front rather than hidden
  inside the app.
- **Non-token mutual-storage networks.** One commenter (`phs318u`) described an
  ideal alternative: a redundant, non-blockchain storage cooperative where
  contributing storage and uptime earns proportional capacity and priority.

## What people do not want

- **"Decentralization" claims backed by centralized infrastructure.**
  Discovering that the app talked to `firestore.googleapis.com` and relied on
  Slik's company-paid Storj accounts triggered immediate skepticism
  (`yupyup54133`, `gtsop`, `mmastrac`, `djrogers`, `beedrillzzzzz`).
  Commenters drew a sharp line between distributed blob storage and genuine
  decentralization where no single company can take down access.
- **Closed-source "zero-knowledge" web apps.** Security-minded readers
  (`woofcat`, `hedora`, `Strom`, `CodeWriter23`, `ketzu`) rejected claims of
  "no backdoors — even if we wanted, we could never access them." A hosted web
  app can silently serve compromised JavaScript to exfiltrate a user's seed
  phrase under employee malice, CDN compromise, or legal coercion.
- **Imprecise whitepapers and crypto-marketing buzzwords.** Readers tore into
  the whitepaper for claiming files were stored on an unnamed "immutable
  blockchain," omitting asymmetric/key-exchange details, and leaving sharing
  key transport under-specified (`trompetenaccoun`, `cookiengineer`, `detaro`,
  `Comevius`, `throwaway02394`, `nielsole`). Several commenters expressed blunt
  Web3/blockchain fatigue (`0xbadcafebee`, `cab404`, `whoisninja`).
- **Misleading "lifetime" storage promises.** Advertising "lifetime storage"
  that actually meant 10 years drew harsh criticism (`trompetenaccoun`, `trog`,
  `garyrob`, `no_time`) as a trust-destroying red flag, especially from an
  early-stage startup.
- **Unremovable private data on public networks.** Several users (`_ea1k`,
  `Saris`, `bananabernhard`, `gentleman11`) refused to place private encrypted
  files onto public IPFS/Filecoin networks where unpinning does not guarantee
  deletion, warning that any key leak, cipher flaw, or future cryptanalysis
  (including quantum "harvest now, decrypt later") would expose historical
  files permanently.
- **Access-pattern and metadata leakage passed off as solved.** Cryptographer
  `Comevius` pointed out that even with client-side decrypted search indices,
  observing which and how many encrypted chunks a client subsequently fetches
  can still leak correlations (mitigating this rigorously requires ORAM or
  decoupled fetch patterns).

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| What "decentralized" actually means vs. Firebase/closed source | ~35 comments | Deep taxonomy debate (`gtsop`, `austincheney`, `api`, `pcthrowaway`, `systemvoltage`, `beedrillzzzzz`) separating centralized, federated, distributed, and P2P systems across storage, compute, and trust. Strong consensus that Firebase-backed closed-source software is not truly decentralized. |
| Syncthing, Dropbox Smart Sync, and mobile filesystem limits | ~30 comments | Users praised Syncthing for local P2P sync (`smoldesu`, `apetrovic`, `XorNot`) and noted Resilio/BT Sync stagnation, Nextcloud WebDAV slowness, and git-annex; main unmet needs were iOS support, Android filesystem friction (`anderspitman`, `hagbard_c`), transparent on-demand browsing (`akvadrako`, `howdydoo`), and encrypted delta sync (`mNovak`). |
| Web-app trust, backdoors, and verifiable client delivery | ~20 comments | Whether hosted web apps can ever credibly promise zero-knowledge E2EE (`hedora`, `Strom`, `CodeWriter23`) compared to open-source, signed, deterministic native builds distributed via audited packages. |
| Encryption, search leakage, sharing keys, and whitepaper rigor | ~25 comments | Technical scrutiny of AES-GCM, access-pattern leakage after client-side search (`Comevius`), private-key transport in link/QR sharing vs. Signal X3DH/Double Ratchet (`throwaway02394`), post-quantum risk (`gentleman11`), and whitepaper inaccuracies (`trompetenaccoun`, `cookiengineer`, `ketzu`). |
| Pricing, "lifetime = 10 years," and crypto business model | ~20 comments | Pushback on "lifetime (10 years)" copy (`trog`, `garyrob`), hidden pricing, Solana vs. fiat preference, and how SlikSafe's pricing relates to Storj's open-source partner revenue-share model (`no_circuit`). |
| IPFS immutability vs. private data deletion | ~12 comments | Whether putting private encrypted data onto public IPFS creates unacceptable permanent exposure if keys or algorithms ever break (`_ea1k`, `bananabernhard`, `gregwebs`, `neximo64`). |

## Implications for Collective

SlikSafe's reception is a valuable cautionary tale for Collective because both
projects target everyday encrypted file preservation and sharing
([project goals][readme]):

- **Aligns well with Collective's design decisions:**
  - *Native, open-source, local-first binary instead of a hosted SaaS:*
    Collective's single native `collective` binary and language-neutral stored
    format specs avoid both the mutable-web-app trust problem and startup
    shut-down risk (starkly illustrated by `sliksafe.com` now returning HTTP
    525) ([ADR 0001][adr-0001], [ADR 0004][adr-0004], [ADR 0011][adr-0011]).
  - *Chunked Merkle DAGs and tiered on-demand access:* Content-addressed Merkle
    DAGs naturally support deduplicated delta updates (reusing unchanged
    objects across edits) and on-demand page verification for collections
    larger than a device's local storage budget ([ADR 0001][adr-0001],
    [ADR 0002][adr-0002], [ADR 0011][adr-0011]).
  - *Private Community pools alongside Public Commons:* Rather than pushing
    sensitive personal files onto an open global network where deletion is
    impossible, Collective's Private Community posture scopes encrypted storage
    to trusted peers and explicitly documents at-rest and access-pattern
    boundaries ([ADR 0012][adr-0012]).
  - *Explicit, audited capability sharing:* Collective specifies `ObjectRef`
    capabilities, zero-secret/delegated access envelopes, and forward-only
    revocation directly in public specs rather than vague marketing copy
    ([ADR 0010][adr-0010], [ADR 0011][adr-0011]).
- **Risks and priorities this feedback reinforces:**
  - *Never overclaim decentralization or security guarantees.* Be brutally
    honest about what is implemented versus planned, what metadata remains
    visible (such as access patterns or object sizes), and why revocation is
    forward-only rather than retroactive erasure ([ADR 0010][adr-0010],
    [ADR 0012][adr-0012]).
  - *Keep specs rigorous and terminology exact.* Technical evaluators
    immediately lose trust when whitepapers blur blockchains, content
    addressing, and encryption primitives. Byte-exact specs and test vectors
    under `spec/` are a major credibility asset ([ADR 0004][adr-0004]).
  - *Prioritize Linux and cross-platform packaging plus real on-demand UX.*
    Early adopters strongly favor Linux support, signed/reproducible native
    builds, and browsing large shared collections without eagerly downloading
    everything ([ADR 0011][adr-0011]).
  - *Document key-loss and recovery clearly.* Users need clear, honest guidance
    on backup and recovery of root keys and envelopes before trusting a system
    with important datasets.

[hn-thread]: https://news.ycombinator.com/item?id=29637188
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
