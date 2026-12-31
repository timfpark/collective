---
title: Decentralized, local-first storage
description: What a participant can do alone and when it must coordinate with others.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - storage
  - local-first
estimated_reading_time: 2
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Each participant chooses how much space to contribute and what to keep.
With the necessary data, permissions, and space, it must be able to read
and verify a retained version and stage changes (save proposed edits
locally) without contacting anyone.

Require coordination only for results that depend on others, such as
fetching missing data, accepting a shared revision, or confirming another
copy. The participants involved must be able to do this without a central
service or network-wide agreement.

Status: Accepted

## When a branch goes offline

Imagine a group of libraries preserving 50 TB of public-domain books.
One branch can contribute 500 GB. Requiring a full copy would exclude it.
The branch keeps local history books for its readers and offers the rest
of its space to preserve other titles. Storing a book for someone else
does not grant permission to read it.

When the connection fails:

- **Reading a retained book.** An authorized reader can open the town
  history. Keeping it available offline means retaining both the text and
  the information needed to find and verify that edition.
- **Staging a correction.** A volunteer can save a correction against
  that edition. Success means the branch saved the edit, not that another
  branch received, accepted, or backed it up. The volunteer can offer it
  to others after reconnecting.
- **Requesting a missing book.** If the branch has only a catalog entry
  for the atlas, report it as unavailable locally, not missing from the
  collection. Once connected, the branch can request it from any reachable
  participant willing to supply it.

## What survives the original host

Suppose only one other branch reports having the atlas. Our branch can
use spare space to keep a copy. If the first branch leaves, others can
now copy the atlas from ours. No one needs a complete inventory, but
reports can be incomplete or stale. Several branches may copy the same
atlas while overlooking another book.

Choosing to keep the atlas does not mean it has arrived. Saving it locally
says nothing about copies elsewhere. Report another copy only with
evidence from another branch. Checking that it can supply the same edition
today does not guarantee it will still have it tomorrow.

If the original host leaves permanently, the remaining branches can still
serve what they hold. A reader with a trusted reference to the cited
edition can check that the parts retrieved from several branches match it
without consulting the host. That check cannot establish that the edition
is the latest. A reference cannot recreate a lost chapter, and surviving
text alone may not be enough to verify the edition.

## Alternatives and trade-offs

- **One host** simplifies cataloging and publishing but bears the full
  storage cost. An outage cuts off access to books held only there.
  If the host never returns, those books are lost.
- **Distributed storage with a required central catalog** makes it easier
  to locate copies and spot gaps. A catalog outage blocks lookups even
  when the books are online. Collective can use a catalog to help branches
  find each other, but branches that already know each other must still
  be able to exchange and verify books without it.
- **Consensus on every write** gives edits a single order by requiring
  participants to agree before saving them. An isolated branch cannot
  get that agreement. Collective accepts that independent edits may
  conflict and need to be reconciled when shared.

Data formats, encryption, and the algorithms for placing and finding
copies are separate decisions.
