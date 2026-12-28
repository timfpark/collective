# Filecoin, StorJ and the problem with decentralized storage (part I)

- **Source URL:** [Random Oracle (blog.randomoracle.io)][source-final]
  (originally posted on [randomoracle.wordpress.com][source-orig], which
  redirects to the current domain)
- **HN discussion:** [HN item 26905948][hn-thread] (summarized in
  [discussion.md](./discussion.md))
- **Article date:** December 7, 2019
- **HN discussion date:** April 22, 2021
- **Author:** Cem Paya (*Random Oracle*)
- **Series note:** Part I of a two-part critique; [Part II][part-ii] examines
  retrieval incentives when hosts prove possession but withhold data.

## Overview

In this essay, security engineer Cem Paya examines the economic and technical
premises behind token-incentivized decentralized storage networks, focusing on
[Filecoin][filecoin] and [Storj][storj] (styled "StorJ" in the post). Written
in late 2019 during the post-ICO era, the piece notes that decentralized file
storage stood out as an unusually plausible "utility token" use case: instead
of relying purely on speculation, tokens buy a tangible service (remote
backup).

Paya's central thesis is that once client-side encryption is recognized as
independent of the storage backend, decentralized storage markets collapse into
a commodity competition on cost, speed, and reliability — dimensions where
centralized cloud hyperscalers hold structural advantages that cryptographic
proof-of-storage mechanisms actually worsen rather than overcome.

## Technical architecture and key claims

The article builds its argument in three stages:

- **Privacy is orthogonal to storage decentralization.** Decentralized networks
  frequently advertise end-to-end encryption so storage hosts cannot inspect
  customer files. Paya argues this is a "red herring" for changing the
  underlying storage market: users who distrust cloud providers already have
  bring-your-own-encryption tools — from dedicated services like
  [Tarsnap][tarsnap] to encrypting cloud volumes with LUKS or BitLocker-To-Go
  over iSCSI (e.g., via AWS Storage Gateway), or simply GPG-encrypting
  enterprise backups before uploading to AWS, Azure, or GCP. External client
  encryption is also more flexible than a fixed, protocol-mandated scheme
  (citing the [Storj v3 whitepaper][storj-v3]) because organizations can retain
  their existing key-management workflows.
- **Commodity competition favors hyperscaler economies of scale.** Without
  privacy as an exclusive differentiator, remote storage competes on three
  measurable axes: *cost* per gigabyte-month, *speed* of download and upload,
  and *reliability* (both near-100% durable recovery and continuous
  availability). Paya argues that hyperscalers investing in specialized data
  centers and petabyte-scale operations hold a decisive unit-cost advantage
  over hobbyists contributing spare home drives.
- **Proof-of-storage undermines the "zero-marginal-cost idle capacity" pitch.**
  Defenders of decentralized markets argue that spare consumer drives already
  exist and cost nothing extra to fill. Paya counters that without legal
  contracts or enforceable remedies against anonymous operators, networks must
  enforce honesty cryptographically via *proofs-of-data-possession* (PDP) or
  *proofs-of-storage*. Hosts must periodically compute cryptographic proofs
  over stored data and publish them so payment can be conditioned on ongoing
  retention (verified by the owner using only a compact fingerprint). That
  requirement prevents hosts from keeping backups on powered-off PCs or cold
  offline media: hardware must stay online and actively burn compute and power.
  Because storage cost scales inversely with access latency (as illustrated by
  tape vaults and AWS Glacier), mandatory periodic proofs foreclose the very
  cold-storage tier most capable of undercutting centralized cloud pricing.

## Scope, limitations, and stated trade-offs

- **Focus on paid backup markets.** The essay evaluates decentralized storage
  strictly as a commercial substitute for cloud backup (AWS S3/Glacier, Azure,
  GCP). It does not evaluate censorship resistance, public archival
  preservation, local-first offline access, or volunteer community pooling.
- **Conflation of distinct architectures.** Part I treats Filecoin and Storj
  together under a blockchain proof-of-storage model. As the
  [Hacker News discussion](./discussion.md) later surfaced, Storj's CTO
  disputed this grouping, noting that Storj does not run a blockchain and uses
  lightweight statistical audits plus erasure coding rather than heavy
  on-chain proofs.
- **Deferred retrieval problem.** Paya explicitly leaves a second structural
  challenge to [Part II][part-ii]: proving that a remote host still holds your
  bits does not guarantee it will actually transmit them back when you need to
  recover your data.

## Relevance to Collective

Paya's critique sharpens why Collective is **not** designed as a
token-incentivized commercial cloud-storage marketplace
([project goals][readme]):

- **No tokens, no global billing, no on-chain proof markets.** Collective
  avoids blockchains, financial staking, and heavy on-chain storage proofs,
  relying instead on bounded, randomized live-byte challenges where needed
  ([ADR 0012][adr-0012]). Participants store collections and communities they
  personally value within explicit local capacity budgets, rather than
  competing with S3 on commodity dollar-per-terabyte economics
  ([ADR 0001][adr-0001], [ADR 0011][adr-0011]).
- **Encryption is cleanly separated from blind storage.** Consistent with
  Paya's observation that confidentiality should not require trusting the host,
  Collective keeps storage hosts schema-agnostic and blind to plaintext while
  still supporting built-in capability encryption and delegated sharing so
  sharing remains practical by default ([ADR 0003][adr-0003],
  [ADR 0010][adr-0010], [ADR 0012][adr-0012]).
- **Differentiators beyond commodity backup.** Collective's core value
  proposition is offline-first local reads, verifiable immutable Merkle DAG
  history, community-scoped replication via verifiable shards, and freedom from
  single-vendor custody — not beating AWS Glacier on cold-archive cost
  ([ADR 0002][adr-0002], [ADR 0013][adr-0013], [ADR 0014][adr-0014]).
- **Retrieval and availability tested empirically.** Rather than assuming
  incentives guarantee recovery, Collective models host churn, availability,
  and retrieval latency directly in deterministic simulations evaluated against
  an eight-dimension scorecard ([ADR 0005][adr-0005], [ADR 0008][adr-0008]).

[source-orig]: https://randomoracle.wordpress.com/2019/12/07/filecoin-storj-and-the-problem-with-decentralized-storage/
[source-final]: https://blog.randomoracle.io/2019/12/07/filecoin-storj-and-the-problem-with-decentralized-storage/
[part-ii]: https://randomoracle.wordpress.com/2019/12/10/filecoin-storj-and-the-problem-with-decentralized-storage-part-ii/
[hn-thread]: https://news.ycombinator.com/item?id=26905948
[filecoin]: https://filecoin.io/
[storj]: https://storj.io/
[tarsnap]: https://www.tarsnap.com/
[storj-v3]: https://storj.io/storjv3.pdf#page=42
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
