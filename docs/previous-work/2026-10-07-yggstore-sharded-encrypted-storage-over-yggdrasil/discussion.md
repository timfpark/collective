# yggstore Hacker News feedback summary

Summary of the Hacker News discussion on
[Sharded, encrypted storage between friends over Yggdrasil][hn-thread]
([peterretief/yggstore][yggstore-repo], summarized in
[article.md](./article.md); posted October 7, 2026; 28 points and 9 comments
across 2 top-level threads, with participation from author Peter Retief as
`peter_retief`).

## Context

`yggstore` was shared on Hacker News as a friend-to-friend encrypted sharded
storage system running over the [Yggdrasil][yggdrasil] mesh network (and has
since broadened in its README into a cooperative small-box hosting platform
for websites and email). Although small, the thread is unusually high-signal:
commenters zeroed in immediately on three classic hard problems in cooperative
P2P storage — reclaiming orphaned encrypted shards, forensic metadata leakage
from liveness protocols, and enforcing hard cryptographic and quota boundaries
even among friends.

## What people want

- **Decentralized backup using existing spare home NAS capacity.** Commenters
  strongly liked the premise of pooling unused disk space on personal NAS
  boxes and low-power home hardware instead of paying recurring cloud-backup
  fees, comparing the concept to [Tahoe-LAFS][tahoe-lafs] while wondering why
  earlier friend-net designs struggled to scale beyond local networks.
- **Safe reclamation of orphaned encrypted data.** Commenters pointed out that
  when only the original writer can delete a shard, a single lost config or
  key stub permanently leaks disk space across the rest of the group. They
  asked for clean garbage-collection paths — such as periodic liveness
  confirmation ("anti-challenge") or flagging stale data for manual operator
  review before reclaiming storage.
- **Explicit, user-approved storage budget guardrails.** To protect node
  operators from runaway consumption without heavy friction, one commenter
  proposed a configurable "high-water" threshold that triggers a real-time 2FA
  prompt whenever a large create or copy operation tries to exceed the normal
  storage budget.
- **Real cryptographic and security boundaries even between friends.**
  Commenters insisted that healthy friend-net software still needs
  well-engineered, enforceable security primitives and usable PKI rather than
  treating friendship as a substitute for security controls.

## What people do not want

- **Orphaned shards occupying helper disks forever.** Permanently stranded
  ciphertext that neither the writer (who lost keys) nor the helper (who lacks
  deletion authority) can clean up was flagged immediately as an operational
  dealbreaker.
- **Liveness checks that create forensic links between helpers and key
  holders.** In response to the "anti-challenge" proposal, a commenter noted
  that requiring storing nodes to periodically ping the writer to verify the
  key stub exists hands law enforcement proof of active, ongoing contact
  between the host holding ciphertext and the online node holding the
  decryption key.
- **"We're friends" used to excuse weak security or unusable PKI.** One
  commenter sharply rejected framing informal early-internet trust as a
  feature, arguing that trust depends on reasonably enforceable boundaries and
  that difficult PKI setup is a UX failure to fix, not a reason to skip
  cryptography.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Orphaned shards vs. forensic linkability | 3 comments (`#0`) | `myself248` identified permanent storage leaks from writer-only deletion and proposed periodic key-stub "anti-challenges" or manual review; `peter_retief` agreed it is a real gap; `elevation` warned that periodic writer challenges create an active forensic link between ciphertext holders and key holders. |
| Tahoe-LAFS precedent, quotas, and friend-net trust | 6 comments (`#1`) | `phr0k` compared `yggstore` to Tahoe-LAFS and highlighted spare NAS capacity; `peter_retief` framed the concept around early-internet trust and floated joining fees; `aa-jv` suggested high-water quota alerts with 2FA approval; `xtajv` pushed back forcefully against skipping enforceable crypto/PKI in friend networks; `fizzbuzzbarbazz` stressed only pooling with actual friends. |

## Implications for Collective

Even at 9 comments, this thread surfaces design tensions directly relevant to
Collective ([project goals][readme]):

- **Design retention and garbage collection without requiring online writer
  pings.** Collective's model avoids both stranded-ciphertext traps and
  writer-liveness metadata leaks: each host enforces its own local storage
  limits and retention policies ([ADR 0001][adr-0001]), while collections
  advance through verifiable signed heads and shard manifests
  ([ADR 0013][adr-0013], [ADR 0014][adr-0014]). A host can retire unreferenced
  editions or drop a collection unilaterally without querying the original
  author to prove key possession.
- **Avoid forensic coupling between blind helpers and key holders.** The
  warning about periodic writer-to-helper key checks directly validates
  Collective's blind-host boundary ([ADR 0003][adr-0003]), at-rest storage
  blinding, and metadata-minimizing threat model ([ADR 0012][adr-0012]): a
  helper storing encrypted shards should never need ongoing cryptographic
  handshakes with the key holder just to maintain storage hygiene.
- **Pair Private Community trust with real cryptography and clear quotas.**
  Collective's Private Community posture ([ADR 0012][adr-0012]) aligns with
  friend-net and co-op backup motivations, while keeping strong capability-key
  cryptography ([ADR 0010][adr-0010]) and explicit Day-1 storage-budget
  consent ([ADR 0011][adr-0011]) mandatory rather than optional.
- **Learn from Tahoe-LAFS's usability lessons.** Giving users familiar local
  filesystem workflows and frictionless single-link / zero-secret onboarding
  ([ADR 0011][adr-0011]) is essential so cryptographic boundaries stay easy
  enough that participants never feel tempted to bypass them.

[hn-thread]: https://news.ycombinator.com/item?id=49988550
[yggstore-repo]: https://github.com/peterretief/yggstore
[yggdrasil]: https://yggdrasil-network.github.io/
[tahoe-lafs]: https://www.tahoe-lafs.org/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
