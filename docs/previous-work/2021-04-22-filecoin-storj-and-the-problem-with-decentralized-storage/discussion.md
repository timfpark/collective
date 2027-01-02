# Filecoin, Storj, and decentralized storage Hacker News feedback summary

Summary of the Hacker News discussion on Cem Paya's 2019 essay
[Filecoin, StorJ and the problem with decentralized storage (part I)][article]
(summarized in [article.md](./article.md); [HN item 26905948][hn-thread],
posted April 22, 2021 by `arthur2e5`; 126 points and 114 fetched comments
across 20 top-level threads, with a substantive rebuttal from Storj CTO JT
Olio, posting as `jtolds`).

## Context

The linked essay argues that decentralized storage tokens like Filecoin and
Storj cannot beat centralized clouds on cost, speed, or reliability because
client-side encryption is already possible on S3/Glacier and periodic
cryptographic proofs-of-storage destroy the economics of idle cold drives.

The Hacker News thread broadened well beyond Paya's original post into a candid
debate over cloud egress pricing, erasure coding versus replication, Sybil
risks in anonymous node pools, host legal liability, and whether small teams
want "bring your own cloud" peer pooling rather than speculative tokens.

## What people want

- **Built-in zero-knowledge defaults that still support sharing.** While
  commenters agreed users *can* layer Tarsnap or GPG over S3, both practitioners
  (`yosito`) and Storj's CTO (`jtolds`) stressed that most users never configure
  bring-your-own-encryption — and ad-hoc client encryption breaks delegated
  sharing. Default client-side encryption with hierarchical key delegation was
  valued as a practical usability win.
- **Built-in geographic redundancy without hyperscaler egress fees.** Multiple
  commenters highlighted AWS S3's steep egress charges (~$0.09/GB or $90/TB)
  and multi-region transfer markups (`gruez`, `edem`, `brutaltruth`, `dannyw`).
  Default multi-region erasure coding (e.g., recovering data from 20 of 80
  nodes) and predictable USD-pegged pricing (e.g., Storj's $4/TB/mo) drew real
  interest (`yosito`, `jtolds`, `ranguna`).
- **Friend-pooled and small-team "bring your own cloud" infrastructure.** One
  of the richest threads (`omginternets`, `fwip`) argued that token ventures
  overestimate tiny financial payouts ("pimping out my hard-drive for a couple
  of cents") while ignoring a concrete desire: freelancers, hackers, and small
  distributed teams pooling their own hardware without a centralized billing
  admin or single corporate account owner.
- **Content-addressed portability across local, dedicated, and peer storage.**
  Several commenters praised content addressing (`capableweb`, `fwip`,
  `pessimizer`) for decoupling *what* data you need from *where* it lives,
  letting users mix local drives, hosted servers, and peers behind one API
  without vendor lock-in.
- **Clear separation of distinct architectures.** Readers appreciated `jtolds`
  distinguishing lightweight, non-blockchain, erasure-coded networks (running
  on Raspberry Pis with statistical audits) from heavy blockchain/proof-of-
  storage designs like Filecoin.
- **Censorship and vendor-takedown resilience for public or sensitive copies.**
  Even critics of token economics acknowledged value in keeping an extra copy
  independent of single-vendor account termination or public-content takedowns
  (`brutaltruth`, `300bps`, `jlizzle30`, `krrrh`).

## What people do not want

- **Unverifiable reliability and "faith-based decentralization."** Enterprise
  operators (`SavantIdiot`) resisted moving critical data off certified
  11-nines cloud services onto anonymous machines with unknown specs. Critics
  (`ChainOfFools`, `ethn`) emphasized that anonymous node pools cannot prove
  independence against Sybil attacks, cartels, or botnets without sacrificing
  operator privacy.
- **Retrieval extortion and incentive failures.** Commenters repeatedly zeroed
  in on the gap between proving possession and serving bytes (`prepend`,
  `mediocregopher`, `ruggeri`, `qyi`): a host can pass storage proofs while
  blocking outbound transfers, demanding extra payment, or abandoning contracts
  if token prices surge.
- **Token volatility, accounting hassle, and capital lockup.** Users rejected
  managing speculative coins, exchange risk, and tax/accounting friction just
  to store files (`krrrh`, `Proven`, `ranguna`). Collateral/staking bonds were
  also noted to lock up capital without guaranteeing data stays online if
  forfeiting the bond becomes cheaper than operating (`wmf`).
- **Legal liability for unknowingly hosting illegal material.** Potential node
  operators (`hanklazard`) refused to host arbitrary encrypted third-party
  files out of fear of prosecution over CSAM or other illegal content, noting
  that small operators lack legal budgets to fight aggressive prosecutors even
  under DMCA/CDA safe harbors.
- **Operational complexity when simple cloud APIs suffice.** Pragmatists
  (`Proven`, `300bps`) favored S3's simplicity ("put, get, delete, pay") and
  cheap archival tiers (Glacier Deep Archive at ~$1/TB/mo when restores are
  rare) over complex decentralized stacks with unclear commercial fit.
- **Heavy hardware requirements and energy waste.** Commenters pointed out
  Filecoin's steep mining hardware requirements (`jtolds`) and doubted that
  wrangling unreliable residential devices beats optimized datacenters or ISP
  edge caches (`wmf`, `benlivengood`).

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Retrieval guarantees, SLAs, and collateral slashing | ~30 comments | Whether open-source code and staked collateral act as an enforceable SLA, or whether hosts can still pass storage proofs while throttling/withholding downloads. Discussed incremental block payment channels, erasure coding (20-of-80 recovery), and reputation-bearing Storj Satellites. |
| Cloud pricing, egress markups, and Glacier traps | ~25 comments | AWS S3/Glacier storage can be ~$1/TB/mo, but ~$0.09/GB ($90/TB) egress and cross-region transfer fees dominate restore/serving costs. Compared S3, Glacier, Backblaze B2, and Storj ($4/TB/mo fixed in USD). |
| Organizational policy, friend pooling, and structurelessness | ~20 comments | `omginternets` asked when organized teams benefit from decentralized infrastructure ("hacker-garage" pooling without a single cloud admin); `ChainOfFools`, `pessimizer`, `JoshuaDavid`, and `lxdesk` debated Jo Freeman's *Tyranny of Structurelessness*, distributed vs. decentralized systems, federated email/Matrix, CoBox, and Beaker/Hyperdrive. |
| System comparisons: Storj vs. Filecoin vs. Sia vs. IPFS | ~20 comments | Storj CTO `jtolds` rebutted the post's conflation of Filecoin (blockchain, heavy proofs) and Storj (non-blockchain, statistical audits, erasure codes, Raspberry Pi nodes). Other threads compared Sia/Skynet, ScPrime, Arweave, and whether IPFS is retrieval vs. storage (usable with plain paid pinning instead of Filecoin). |
| Enterprise reliability and Sybil/decentralization proof | ~12 comments | Tension between explaining "11-nines" cloud guarantees vs. erasure-coded math over N anonymous peers whose independence cannot be cryptographically proven without deanonymizing operators. |
| Host legal liability for unknown content | ~6 comments | Whether DMCA/CDA safe harbors protect small storage operators from legal risk over encrypted illegal content, and how takedown demands interact with paid storage deals. |
| Energy efficiency and home-node feasibility | ~5 comments | Skepticism that residential Wi-Fi/consumer hardware can beat FAANG datacenters or existing ISP edge caches (citing Spotify and Joost dropping P2P). |

## Implications for Collective

This discussion directly validates several foundational choices in Collective
while underscoring operational realities that Collective must communicate and
measure carefully ([project goals][readme]):

- **Aligns well with Collective's design decisions:**
  - *Community pooling over token marketplaces:* Commenters rejected chasing
    pennies in volatile tokens and instead asked for trusted groups ("friends
    and colleagues") pooling their own hardware without a centralized billing
    owner. Collective's non-token, explicit-consent local budgets and Private
    Community pools match this motivation directly ([ADR 0001][adr-0001],
    [ADR 0011][adr-0011], [ADR 0012][adr-0012]).
  - *Default encryption that preserves delegated sharing:* `jtolds`'s defense of
    hierarchical encryption mirrors Collective's design: keep hosts blind to
    plaintext while embedding capability-based `ObjectRef` encryption and
    delegated access envelopes so sharing works cleanly out of the box
    ([ADR 0003][adr-0003], [ADR 0010][adr-0010]).
  - *Content-addressed portability across mixed hosts:* Supporting uniform
    verification across local disks, always-on community anchors, and peers via
    self-describing CIDs and transport-independent seams captures the
    portability commenters praised ([ADR 0002][adr-0002],
    [ADR 0006][adr-0006], [ADR 0009][adr-0009]).
  - *Redundancy-agnostic verifiable shards:* Collective's shard layer cleanly
    separates object inventory verification from future redundancy strategies
    (including erasure coding alongside replication) ([ADR 0014][adr-0014]).
- **Risks and priorities this feedback reinforces:**
  - *Prove retrieval reliability empirically, not rhetorically.* Skeptical
    operators rightly distrust hand-wavy availability claims. Collective's
    deterministic simulator and eight-dimension scorecard should remain the
    evidence base for durability and retrieval under churn and correlated
    outages ([ADR 0005][adr-0005], [ADR 0008][adr-0008]).
  - *Keep host resource footprints low and voluntary.* Avoid heavy background
    proof computations that turn low-power community machines (such as
    Raspberry Pis or laptops) into costly servers.
  - *Address host-liability concerns through collection-scoped consent.* Never
    force participants to host arbitrary strangers' unknown data; scoping
    donated storage to chosen archives and trusted communities remains
    essential ([ADR 0011][adr-0011], [ADR 0012][adr-0012]).

[article]: https://blog.randomoracle.io/2019/12/07/filecoin-storj-and-the-problem-with-decentralized-storage/
[hn-thread]: https://news.ycombinator.com/item?id=26905948
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
