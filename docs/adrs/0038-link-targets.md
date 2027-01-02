---
title: Choosing a share, snapshot or collection link
description: Which link to copy when a reader and a share are both called blog.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - cli
  - snapshots
  - collections
  - citations
estimated_reading_time: 3
subsystems:
  - CLI
  - Versioning
  - Docs
---

## Decision summary

**Cite what you read with `collective link --snapshot blog`.** The
citation stays on the reader's selected content. Use `--collection`
instead to pass on the living collection link, even if you chose to
stay on one release. Collective 0.1 will not issue citations for the
release itself. Reserve `--publication` for that purpose.

**Repeat what you offer with `collective link --share blog`.** The
shortcut `collective link blog` is for a share only. If a reader has
the same name, require an explicit choice. Never contact a peer.

**Scope.** [#597](https://github.com/timfpark/collective/issues/597)
decides the future command-line interface for plaintext public links.
Human merge required. No change to the preview, formats, permissions
or network access.

Status: Accepted; amends
[ADR 0032](./0032-collective-0-1-acceptance.md);
amends [ADR 0035](./0035-collection-cli.md);
amends [ADR 0037](./0037-fixed-and-following-readers.md)

## What will the recipient get?

- A **snapshot citation** `F` is `collective://public/<R>?v=<version>`.
  `R` is the content identifier (CID) of the exact public data root.
  Use the supported snapshot link version, not a schema version. No
  name, path or peer hint. It opens locally only, never follows updates
  and does not promise anyone kept the bytes.
- A **collection link** `U` starts with `collective://collection/<CollectionId>`.
  It identifies the same collection across releases. Preserve its
  approved public contact hints and restrictions. The recipient chooses
  whether to follow. The sender's choice does not travel.
- A **publication** is a signed statement naming a
  [public commit](./0033-public-releases-and-local-history.md#who-can-fetch-what)
  `P`, never a local save. The commit identifies `R`, the optional
  public title and ancestry. Changing just the title changes `P` but
  not `R` or the collection. Neither `F` nor `U` cites that release.
  Do not put `P` in a snapshot URL.

Choose `--snapshot` over `--files` because a
[data root](./0016-application-entity-schemas.md) could describe a
table rather than a directory. Reject the old spelling as an unknown
option. It never shipped. `--fixed` would confuse the reader's choice
with the citation. The new name does **not** change
[ADR 0027's link rules](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade):
only a verified public directory qualifies here. Never convert a draft
or rewrite an old citation.

## Which name does the command use?

A **share** is an active, confirmed offer. An **alias** is the local
name of a joined reader. Use exactly one name as displayed. Each form
selects its own role. Never fall back to the other, even for equal CIDs.

| Form | Result |
| --- | --- |
| `collective link --share <name>` | Repeat the offer's exact URL: `U` for a publication share, the existing fixed link (including any approved hint) for a directory or saved edition. |
| `collective link <name>` | Same as `--share` unless both roles have that name. A reader alone is not a share. |
| `collective link --snapshot <alias>` | Return `F` for the reader's selected root, whether joined by snapshot, fixed on a publication or following. |
| `collective link --collection <alias>` | Repeat only the validated public `U` saved with a verified collection join, fixed or following. Never infer it from a snapshot, pin, name or matching root. |
| `collective link --publication <alias>` | Reserved. Reject before lookup. `share --publication <n>` offers a release; it does not issue a commit citation. |

Sam offers his blog and reads a friend's collection under the same
name. These proposed examples abbreviate URLs and show errors inline:

```text
$ collective link blog
Name matches a share and a reader. Use --share, --snapshot or --collection.
$ collective link --share blog
<Sam's U>
$ collective link --snapshot blog
collective://public/<friend's R1>?v=<version>
$ collective link --collection blog
<friend's U>
```

Requiring a flag costs a few keystrokes. Guessing from the only match
could silently change a script's result after a join or withdrawal.
Use explicit flags in scripts.

## Local output and errors

Resolve the name once at the local owner. For `--snapshot`, capture
the root this reader has verified and adopted, **not** the latest
announcement or a replacement still being saved. A rename or reuse
cannot redirect the result.
All forms, including failures, make **zero peer requests**. Do not
refresh, follow, pin, publish, start sharing or extend consent.

On success write only one public URL and a newline to standard output
(exit `0`). Check the complete link against client and owner policy
before printing. Never echo a raw join argument, substitute a learned
address or expose secrets, private identifiers or rejected input, even
in diagnostics or logs.

On these failures leave standard output empty. Send the message to
standard error. Keep
[ADR 0019's other failures](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures).

| Condition | Exit | Message |
| --- | --- | --- |
| Missing, extra or invalid name; unknown, repeated or combined flags | 2 | `Usage: collective link [--share\|--snapshot\|--collection] <name>` |
| Reserved publication form | 2 | `Publication citations are not available in 0.1.` |
| Both roles, no flag | 1 | `Name matches a share and a reader. Use --share, --snapshot or --collection.` |
| No active share for the requested name | 1 | `No active share. Run collective shares.` |
| No reader for the requested alias | 1 | `Not joined. Run collective ls.` |
| No verified public selection for `--snapshot` | 1 | `No verified public snapshot selected.` |
| Snapshot-only reader or no shareable `U` for `--collection` | 1 | `No collection link for this reader. Ask the publisher.` |

## Before implementation

At human triage, update the proposed commands, help and expected output:

- [#534](https://github.com/timfpark/collective/issues/534): use
  `--snapshot` for `F` and `--collection` for `U`. Check `--share`
  against the confirmed URL, both roles named `blog`, withdrawal,
  rejected forms and zero peer requests.
- [#536](https://github.com/timfpark/collective/issues/536): after a
  verified fixed join by `U`, copy `U` and derive the hint-free `F`
  locally. A join by `F` alone cannot return `U`.
- [#539](https://github.com/timfpark/collective/issues/539): compare
  `--snapshot` for both readers while Publication 2 is delayed. Both
  cite R1. After adoption only Maya cites R2. Jo's original citation
  still opens R1 offline.
