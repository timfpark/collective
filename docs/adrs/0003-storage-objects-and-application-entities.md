---
title: Storage objects and application entities
description: What a host must see to preserve a book it cannot read.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - storage
  - objects
  - entities
estimated_reading_time: 6
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Every **object** (a stored unit of an immutable edition) has two parts,
and its identifier covers both:

- **Links** list the identifiers of the children it needs and nothing
  else: no names, types or keys. Anyone with the object can read them.
- The **payload** holds an **entity**, the application's own data, along
  with its type and schema version (which layout to read). Only the
  payload may be encrypted. Hosts never interpret it.

A link means the object is incomplete without that child. List each
child once, sorted by identifier so the order reveals nothing, or
declare that there are none. The payload repeats the identifiers where
it uses them, so readers can check the list. If it only mentions another
object, leave that one out of the links.

**Hosts** check each object against its identifier, keep and serve its
exact bytes, and follow its links to find the rest. Visible links let a
host keep just part of an edition, a **shard**, without being able to
read it, but the host must say where it stopped. A copy is complete only
if it has every object reachable from its starting point. A host that
cannot read an object's links must say so, never assume there are none.

**Applications** decide which references an entity needs, build the
links from them when writing, and report any mismatch when reading.
Hosts cannot detect one.

This covers all data and metadata in an edition, but not working drafts
or a host's local records.

Status: Accepted

## Keeping a book without the key

[ADR 0001](./0001-decentralized-local-first-storage.md) lets a branch
host a book it has no permission to read. Suppose it agrees to keep the
[town history](./0002-immutable-content-addressed-merkle-dags.md),
knowing only the book's identifier, `B1`. It has neither the key nor
software for the format. The object contains:

| Part of `B1` | Contents                                                                          | Who can read it                             |
|--------------|-----------------------------------------------------------------------------------|---------------------------------------------|
| Links        | `P1` and `Q`                                                                      | Anyone with the object                      |
| Payload      | A book, version 1; page 7 is `P1`, page 8 is `Q`; related title is the atlas, `A` | Readers with the key and the right software |

1. **Check the book.** Hash the bytes received and compare the result
   with `B1`. The links are among those bytes, so nobody can have
   changed them without changing the identifier. Keep the bytes as
   received: rebuilding an object from the parts the branch understands
   could change its identifier.
2. **Find the pages.** Read the links, get `P1` and `Q` from any peer,
   and check each the same way. Neither declares any children, so
   nothing is left to find.
3. **Report and serve.** Report a complete copy and supply its objects
   on request. If the publisher disappears, another branch can repeat
   these steps with just `B1` and a peer that has the objects.

The branch uses only the identifier, the bytes and the links. It never
sees the title, the text or the page order, yet it can tell what is safe
to delete. If it later keeps only the corrected book `B2`, which links
to `P2` and `Q`, it can delete `B1` and `P1` but not `Q`.

## Splitting a collection too large for one branch

The full collection takes 50 TB, and the branch has 500 GB to spare.
Visible links let it keep a shard instead. Starting from the collection
root `R1`, it follows the link to `B1` and its pages but stops at `A`.
It need not know that `A` is an atlas, only that it left `A` to others.

The branch can therefore tell an object it chose not to keep from one it
has lost. Holding `R1` and `B1` along with the pages also lets a reader
[check page 7 from a citation](./0002-immutable-content-addressed-merkle-dags.md#verifying-just-the-cited-page).
Deciding where to divide the collection takes only links and object
sizes, so that needs no key either.

## What only a reader can check

An authorized reader checks `B1` the same way, then decrypts the
payload. The book needs `P1` and `Q`, and the links list exactly those.
The atlas is only a mention: the book is complete without it. If `A`
were a link, a complete copy of the book would need the atlas too. The
same goes for linking a corrected book to the one it replaces.

Suppose faulty software leaves `Q` out of the links. The book gets a
different identifier, and a branch that follows its links will
truthfully report a complete copy without page 8. Only a reader can see
the omission. The reader's software must report it even if it already
has `Q`, because hosts will not know to keep that page. It may still
open pages it can verify, so the mistake does not put the book out of
reach. The fix is a new book object, with a new identifier.

An extra link is an error too, because hosts would store something the
book does not need.

## When something is missing or unfamiliar

Intact bytes, a complete copy and a readable book are separate claims.
A host can establish the first two. The third takes a reader with the
key, the right software and every page.

| Situation               | The branch reports                                         | The reader reports                                      |
|-------------------------|------------------------------------------------------------|---------------------------------------------------------|
| `Q` cannot be found     | Incomplete copy: `Q` is not stored here                    | Page 8 is unavailable here, but page 7 is readable      |
| The shard stops at `A`  | Whole shard, with `A` left to others                       | The atlas is unavailable here, but the book is readable |
| The book format is new  | Complete copy, since it never looks at the format          | Intact bytes in an unsupported format, links unchecked  |
| The links leave out `Q` | Complete copy, since it cannot see the omission            | Links do not match the book, so page 8 is at risk       |
| The link format is new  | Intact bytes with unknown children, so not a complete copy | The same, until its software is updated                 |

Checking the bytes first rules out damage. The type and version in the
payload then let a reader tell an unfamiliar format from a wrong key.

## Alternatives and trade-offs

- **Let each application find its children.** With page references only
  in the encrypted payload, outsiders could not see how objects connect,
  and each identifier would be stored once. But finding `Q` or splitting
  the collection would take the key, which
  [hosting should not require](../../README.md#our-goals), and new
  software for every new format. A reader could look up the pages for
  the branch, but then every repair would wait for one.
- **Publish a separate manifest** of everything the book needs. The
  branch could fetch it all at once without seeing how objects connect.
  But then it could not tell which ones a shard should keep together,
  such as a page and the book object that proves its place. Like links,
  a manifest works with any book format but repeats identifiers and can
  leave something out. Unlike links, it can be lost on its own, needs a
  trusted way to tie it to the edition, and must be replaced after every
  correction. Peers can still trade lists to fetch faster, but links
  decide what is complete.
- **Show hosts more**, such as types, page order or total size. These
  could help a branch choose what to fetch first. But hosts that act on
  types need updates when applications change, and page order shows
  which page a correction touched. An owner can send such hints
  privately instead. In the edition, they stay visible as long as any
  copy exists.

We chose links inside each object because one identifier is then enough
to find, check and repair a book, or a shard of a collection too large
for any one host, without the publisher, a reader or a software update.

The main cost is that structure stays visible even when the text is
encrypted. Anyone who gets these objects can count the pages, compare
their sizes and see that `B1` and `B2` share `Q`, so one probably
revises the other. Someone who owns the same book might recognize it
from the page sizes alone. Owners can group or pad pages, at the cost of
larger downloads and less reuse. Encrypting the links for hosts alone
would shut out other observers, but a branch that lost that key could
not repair its copy.

Each child's identifier is also stored twice. Giving its position in the
links instead would make omissions impossible, but nothing would then
record which page the writer meant, so a wrong link could go unnoticed.
Storing both lets readers compare them. Hosts cannot, so an encrypted
collection depends on its writers and readers to check.

New book formats need no changes from hosts. A new link format does:
until they upgrade, they cannot report complete copies of objects that
use it. Keep this shared part small so that it rarely changes.

Exact encodings, encryption and key distribution, schema migration, and
how to divide and replicate a collection are separate decisions.
Whatever they choose, hosts must be able to read links without the
payload's key or decoder.
