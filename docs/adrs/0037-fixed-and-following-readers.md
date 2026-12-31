---
title: Staying on one publication or following a collection
description: How two readers can use the same blog link, catch up after weeks away and decide what to keep offline.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - collections
  - following
  - citations
  - offline reading
estimated_reading_time: 14
subsystems:
  - CLI
  - Versioning
  - Networking
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amends [ADR 0028](./0028-browsing-joined-collections.md);
amends [ADR 0035](./0035-collection-cli.md);
amended 2026-12-30 by [ADR 0038](./0038-link-targets.md)

**The reader chooses, not the publisher.** Maya follows Sam's blog.
Once Publication 2 is verified and readable, her next read uses it
automatically. Say `Updated to Publication 2.` Don't ask again. Finish
a read already in progress on Publication 1. Jo opens the same link
once and stays on Publication 1. An exact citation never moves.

**Check on use, not in the background.** After an absence, verify the
public record of what changed, not every intervening file tree. If the
update cannot be verified or opened, keep the last readable selection
and say why. Following alone does not guarantee offline access.

**Ask separately before keeping files.** A **pin** protects a local
copy against eviction. On a followed name, offer to keep one complete
publication up to date within an agreed limit. Move that reader and
its pin together only after saving the replacement safely. Stopping
updates freezes both. A pin on a specific edition never moves.

**Scope.** [#511](https://github.com/timfpark/collective/issues/511)
decides how to read a single-author, plaintext public collection.
**All transcripts are proposed future behavior.** Human merge required.
No new commands, formats, network access, trial or deployment today.

*ADR 0038 uses `link --snapshot` for the selected content and
`link --collection` for the living link. Neither checks for updates.*

## One link, two readers

Continue [Sam's four saves](./0035-collection-cli.md#four-saves-two-public-releases)
in the [M6 exercise](./0032-collective-0-1-acceptance.md#m6-a-living-collection).
Use separate accounts, each with an explicitly started foreground
`collective host`. Sam has saved edition 1, published just `blog/` and
separately confirmed sharing Publication 1. He sends both readers `U`.

- `U` is a key-free **living collection link** (`collective://collection/`).
  It identifies the collection `B` across releases. A suggested name or
  server is not its identity. The link cannot select a reader's mode.
- `P1` is the first public commit, the record naming the files and
  optional public title. `R1` is the content identifier (CID) of its
  directory. A CID identifies exact stored bytes.
- `F` is an **exact snapshot citation** (`collective://public/`) to R1.
  `F2` cites R2. With no peer hint these work locally only.
  Cite F and `posts/hello-world.html`, not `blog`, the reader's local
  name (**alias**). A commit citation additionally identifies the title
  and ancestry. Neither citation guarantees anyone kept the bytes.

The examples abbreviate identifiers, reviews and repeated network
notices. They show both output streams together. Each post ends in a
newline. Start with no pins, listeners or donations on either reader.

```text
Maya  collective join '<U>'
      Direct, this machine only. Not anonymous.
      B | Publication 1 | R1 verified. Save this reader on this account?
      Follow on use (suggested), stay fixed or cancel: follow
      Joined blog. Following B at Publication 1. Not kept offline.
Jo    collective join --fixed '<U>'              -> blog fixed at P1
Jo    collective link --snapshot blog            -> <F>
Jo    collective link --collection blog          -> <U>
Jo    collective pin add blog                    -> review, confirm; P1 kept
Maya  collective open blog/posts/hello-world.html
      Hello
      VERIFIED blog/posts/hello-world.html at R1 (6 B)
```

Maya starts a second read from her cache. Pause it after it selects R1.
Sam withdraws the first share, finishes the saves and reviews the whole
change since P1, including `next.html`. He signs Publication 2 and
separately confirms sharing it. Delay delivery of directory R2.

```text
Maya  collective open blog/posts/hello-world.html
      Update known; Publication 2 unavailable. Still reading Publication 1.
      Hello
      VERIFIED blog/posts/hello-world.html at R1 (6 B)
Maya  collective link --snapshot blog            -> <F>
      R2 becomes available.
Maya  collective open blog/posts/hello-world.html
      Updated to Publication 2.
      Hello again
      VERIFIED blog/posts/hello-world.html at R2 (12 B)
Maya  collective link --snapshot blog            -> <F2>
      The paused read finishes: Hello, verified at R1.
Jo    collective open blog/posts/hello-world.html -> Hello, verified at R1
Jo    collective link --snapshot blog            -> <F>
Maya  collective unfollow blog                   -> staying on P2
Jo    collective leave blog                      -> P1 still kept offline
Jo    collective open '<F>' posts/hello-world.html -> Hello, verified at R1
```

Repeat Maya's `open` from the same cached P1 in **independent** runs.
The last run includes a third publication while Maya is away.

```text
Bad R2 bytes     Integrity failure; discarded. Still reading Publication 1.
                 Hello (R1)
Rival heads      Conflicting updates. Still reading Publication 1.
                 Hello (R1)
Offline          No update check. Last verified here: Publication 1.
                 Hello (R1)
Back after P2    Checked through Publication 3. P2 files not requested.
                 Updated to Publication 3.
                 New post (R3)
```

The first three reads succeeded **on P1**. None updated the reader.
`open` writes only the exact verified bytes to standard output. Put the
network notice, update or warning, actual root and verification on
standard error, not behind `--verbose`.

## Which choice does the name remember?

For a new U, resolve once, verify the publisher's authority, commit and
usable directory, then offer the choice above. Explain that online use
can check for changes even with a warm cache. Bind the name to B, the
source, selection and mode only on an affirmative answer. Empty input,
cancellation or failed verification creates no reader.

For scripts require **exactly one** of `join --fixed` or `join --follow`
with U. Reject missing noninteractive choices, conflicting flags and
unsupported modes before contact. No silent default.

| Action | Result for this reader only |
| --- | --- |
| `join --fixed '<U>'` | Remember B and the verified publication selected now. Never check for a newer one. Missing bytes can be requested for this selection only. |
| `join --follow '<U>'` | Remember B, the selection and permission to check and advance on use. This local preference is the entire subscription. |
| `follow blog` | Enable that preference on a reader already bound to a verified B. Start from its current selection. No change to any existing fixed pin. |
| `unfollow blog` | Stop checks and freeze the selected publication, not a pending update. Keep the alias, B and any completed pin. No fetch required. |
| `leave blog` | Cancel and drain this reader. Freeze its rolling pin, if any, then forget the reader and its source. Leave other pins, readers and shares alone. Report what remains. |

Repeating a mode change is harmless. An immutable snapshot joins fixed
without a question. Reject `--follow` or `follow` on it, even if a known
collection has identical files. Ask for U as a **separate join**. Never
infer B from a CID, label, peer, folder or pin.

### Duplicate names and identical files

Keep [ADR 0028's snapshot rule](./0028-browsing-joined-collections.md#which-bytes-does-a-name-select).
A repeated snapshot root in the same mode keeps its name and source
without a dial or new slot. For living links, compare **collection
identity and reader choice**, not directory CIDs:

| Request in one account | Result |
| --- | --- |
| Join B following, then repeat with another label or hint | Report the existing follower and selection locally. Do not replace the hint, refresh or weaken a restriction. Refuse incompatible requirements. |
| Join B fixed too, then join another collection C with exactly R1 | Allow `blog` following B, `blog-2` fixed on B and `blog-3` on C. A separate F stays a snapshot. B and C never share authority or update state. |
| `rename blog-2 original` then `unfollow blog` | Keep both fixed names even if both select P1. Never merge readers on mode change. If a repeat matches several, list them and suggest `open` by name. |

Use [ADR 0035's naming rules](./0035-collection-cli.md#which-blog-did-i-open).
Suffix suggestions only. Reject unsafe or occupied `--as` and rename
targets, including case collisions. An explicit fresh `--as` on U can
request a separate view. Rename atomically at the owner. Change the
displayed name, not the source, permissions, selected root or pin.
Never transfer a pin to a new reader reusing the same spelling.

Keep shell `alias/path` and the `[/] reader>` prompt. Inside `blog`,
`original` is a child, never a second alias. Resolve the exact relative
location under the selected root even if an update removed that directory.
Report the failure; `cd /` returns to the local list. Never search another
reader, peer hint or working folder. Updating cannot edit local files,
an [independent copy](./0023-working-folders-and-local-editions.md#starting-from-someone-elses-work)
or Sam's pending changes.

### What survives?

Keep **durable living joins only** as small records in the
[protected account store](./0026-local-store-protection.md). Save each
binding's identity, alias, permitted source reference, mode, selection,
last check and any rolling consent. Keep verified authority, rollback
limits and conflict evidence per B, even across `leave` and rejoin.
Budget records, indexes and proofs; refuse growth rather than forget a
limit. Fail closed on uncertain ownership, protection or recovery.

Closing a client does not close the owner. Owner exit or a crash ends
that owner's sessions. `stop` ends all sessions for this account.
Discard the prompt location, temporary cache, connections and live
grants. Keep the saved choices and pins. Nothing restarts itself. The
next explicitly started host or standalone reader can show the saved
names locally. Only named use can resume work, after rechecking current
permission. Snapshot sessions still restart empty.

`status` distinguishes fixed or following, last check and failure, newest
verified update, selected publication and root, cached bytes, offline
coverage and any blocked pin. Keep working-folder status separate.
`status`, `help`, alias listings, all forms of `link`, rename, stopping
and offline use send **zero** peer requests. `link --snapshot` captures
the selection, never the newest announcement.

## From an update notice to a read

### Check only when asked

An online `open`, directory listing or `cd` **in a followed collection**
requests one bounded update check before selecting the root. An offline
read skips both the check and remote fetches. No polling at startup,
on a timer, on reconnect or across the catalog. A check can reveal
interest, address and timing to the contacted peer. Never register a
follower or send a read receipt. No publisher-side follower list. A
reader starts with 0 B donated, no uploads, announcements, listener or
publishing rights.

Keep [#499](https://github.com/timfpark/collective/issues/499)'s four
lifetimes separate: membership metadata, borrowed work resources,
evictable verified bytes and explicit retention. No dedicated host,
task, timer or socket per idle name. Keep the eight-join control, one
verification at a time, two simultaneous joined reads, **16 MiB total**
raw cache and one separately confirmed share. No scale change here.

Coalesce concurrent checks for the same binding. Share the verification
slot with joins. Bound proof pages, requests, retries, bytes, temporary
buffers and elapsed time per foreground action. Check capacity before
dialing. Refuse excess reads with `Busy`. If just the verifier is busy
or times out, report the deferred check and use the prior selection.
Resume from verified progress on a later use, not an idle retry loop.
Keep local control responsive. Charge shared bytes once, protect
in-use objects and evict even idle roots, **not** names or locations.
A cache miss is not a subscription cancellation.

Request a summary of the **head** (the publisher's signed pointer to
a public commit), not a file list or contents. A hint is not a verified
update. Only the named action can request proofs and then content within
its scope. A lost notification neither cancels the subscription nor
proves nothing changed. Compare verified state on the next check. Report
one transition to the newest usable publication, not one alert per
missed release.

### Verify the public record

Apply [ADR 0013 in order](./0013-commit-history-edition-chaining-and-mutable-heads.md#normative-policy-and-head-validation-order)
on first resolution and catch-up. A peer that supplies the head cannot
choose what the reader trusts.

1. Derive B (`CollectionId`) from the exact initial policy. A policy
   names the publishers and the stewards who can change that policy.
   Verify every missing successor in order: prescribed format, previous
   CID, next number and required endorsements by the previous stewards.
   Require continuity through the accepted policy CID, not just its
   number. A missing or unsupported step is a gap, not consent to skip it.
2. Check the head's collection, policy, minimum sequence and authorized
   publisher signatures over the entire body. Respect any link minimum.
   Compare `(policy_seq, seq)` in that order. Reject rollback. For an
   identical body merge verified signatures and recheck all rivals.
   Persist an accepted higher `latest_verified_head` immediately as the
   new lower bound, **even if the target fails**. Retry the same target
   without counting a replay as a publication.
3. For different valid bodies at the same position preserve all evidence
   and warn. Never break ties by arrival time. A publisher signing both
   freezes advancement under that policy. Competing authorized policies
   freeze automatic policy and head changes pending trusted recovery.
   Check late proofs too. Require ADR 0013's full conflict audit before
   selecting a successor to competing independent publisher groups.
4. Check [public continuity](./0033-public-releases-and-local-history.md#who-can-sign-and-what-advances)
   from the last verified predecessor or the start. Check predecessor
   head hashes, sequence steps and policy transitions. Require the head
   to bind the public number to B and the exact target. Start at 1.
   Increment only for a new public commit naming exactly the previous
   one as parent, even if only the title changed. A refresh of the same
   commit keeps the number. Policy rotation can restart the sequence,
   not the publication number.

**Skipped saves are not missed publications.** Only Sam knows that E1
became P1 and E4 became P2. P1 has no parent. P2 mentions its parent
by CID alone (`Bare(P1)`) and links only to R2. No request, proof,
notice or count for E2 or E3, their notes, IDs or draft-only files.

**Maya missed P2 and returns at P3.** Verify the intervening authority
and public ancestry through P2 to P1, including the required signed
records and public commit metadata. Historical evidence is not a new
head. Charge it as proof traffic. It can grow with the number of
releases. A parent mention grants no access: require explicit coverage
for any needed proof bytes. Without them report a gap. Do **not** walk
P2's tree. Fetch P3, R3 and only the needed path and data missing
locally, reusing unchanged verified objects.

### Select once

For every object verify exact raw bytes against its CID **before**
parsing or caching. Require the supported public commit, its declared
directory, valid schemas, names and exact agreement between required
children and visible links. Only then promote `active_readable_head`.
Readable means the target and directory verified, not that every file
is here. The following alias adopts that release without confirmation,
subject to its own [offline promise](#keeping-one-publication-offline).
Fixed aliases never track this pointer.

Before dispatch capture the binding, source, publication, root and
confined path together. Keep them through every chunk, retry, open
handle and result, even across a rename or concurrent update. Apply
[ADR 0018](./0018-read-only-filesystem.md#reading-just-one-page).
Verify reused bytes. Only a checked directory proves absence. An
evicted root or listed file that cannot be fetched is unavailable,
not deleted. Never substitute an older file under a new root. A failed
read emits no file bytes.

| Event | Reader action |
| --- | --- |
| Offline or failed check | Read the selection if locally available. Show the last successful check, not `latest`. Report missing bytes as unavailable locally when offline. |
| Past `valid_until` | Compare with supplied time. Show `STALE HEAD WARNING`, position and deadline. Inactivity and suppressed updates can look alike. Keep the prior selection. Expiry never invalidates a retained citation. Without a deadline, freshness is unknown. |
| Missing proof, unsupported format, denied request, bad signature, invalid commit or unavailable root | Distinguish the cause. Keep the prior selection and verified limits. With no prior reader, fail the join. Retry missing bytes or verify a corrected successor, never weaken checks. |
| Interrupted update or late reply | Cancel only affected work. Before installing, recheck the binding generation, mode, authority, head and expected selection at the owner. Discard obsolete results. Never redirect one to a reused alias. |

Serialize mode changes and selection. `unfollow` freezes the selection
at the moment it takes effect. Cancel pending refreshes, not a read
already bound to its root. `leave` also drains that reader's reads
before reusing its name. On lost acknowledgement report unknown and
check local state before retrying. Never replay a change blindly.

To see what was missed, explicitly request bounded public history.
Show only verified public order, titles and citations. Label gaps,
unavailable records and truncated windows. Opening an earlier release
checks that release and requested path, without moving the reader or
lowering the rollback limit. An **archive** retains multiple releases.
It needs separate scope, authorization, budget and consent. Never fetch
or pin an optional `HistoryIndex` just to follow. Archive implementation
is deferred.

## Keeping one publication offline

`pin add blog` resolves the displayed selection once. Show the exact
scope, cost and replacement rule. Require separate, default-no consent.
A fixed alias, specific edition or citation gets a **fixed pin**, as in
[M5](./0032-collective-0-1-acceptance.md#m5-your-collection-on-your-computer).
Even a later `follow blog` cannot move it. On a followed alias offer a
**rolling pin** instead. Ask once to keep each verified replacement
and release this claim on the old one. Never infer that grant from a
storage limit. Refuse an unsupported choice.

For either pin, first verify and durably save the complete selection,
required proofs, protected metadata and pin together. If the reviewed
selection changes, stop and review again. No offline claim until success.

In a separate run with larger files, Maya chooses a ceiling:

```text
Maya  collective join --follow '<U>' -> blog at P1
Maya  collective pin add blog
      Following B. Keep P1 (8 MiB), replacing it on updates?
      Maximum per publication: 10 MiB. Keep only one. Confirm? [y/N] y
      Publication 1 kept offline.
Maya  collective open blog/index.html
      Publication 2 needs 12 MiB. Pin limit: 10 MiB.
      Still reading and keeping Publication 1. Review the limit or unpin.
      Index (R1)
Maya  collective unfollow blog -> fixed at P1; P1 still kept offline

      Instead, if P2 fits and is durably saved before unfollow:
Maya  collective open blog/index.html
      Updated to Publication 2. Kept offline. Released rolling pin on P1.
      Index (R2)
Maya  collective unfollow blog -> fixed at P2; P2 still kept offline
```

1. Bind approval to B, the reader, exact starting selection and a hard
   size ceiling including any expressly approved growth. Measure each
   complete replacement, including proofs, against that original ceiling,
   not the last increase or just the changed bytes. Reconfirm a higher
   ceiling even if the account has room. Never retarget an in-progress
   download. Check the [account and disk limits](./0025-local-storage-and-crash-consistency.md#space-to-finish-or-recover)
   too. Charge shared CIDs once. Reserve peak space with **both** copies,
   staging, metadata and recovery overhead. Never spend future deletions.
2. Within those limits automatically prepare the newest eligible release
   on foreground use. Verify the commit, complete reachable tree, every
   reference and required proofs. Protect this staged copy and flush it
   durably **while P1 is still pinned**. On a known failure, cancellation,
   corruption or insufficient space keep P1. Report the reason. Charge
   unfinished work until safely discarded. Never evict a pin to fit.
3. Recheck the approval and expected state under the owner's write gate.
   In one [recoverable switch](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome)
   select P2, install its rolling pin, release **only this rolling claim**
   on P1 and record usage and outcome. Acknowledge after flush. On
   uncertainty block changes and reclamation until recovery establishes
   old or complete new state. No partial offline receipt.
4. Only then may [mark-and-sweep garbage collection](./0013-commit-history-edition-chaining-and-mutable-heads.md#how-garbage-collection-works-without-special-casing-commits)
   reclaim P1-only objects. Mark from all remaining claims via visible
   links, never parent mentions. Preserve shared files, independent fixed
   pins and in-flight reads. Incomplete traversal blocks deletion.

This reader may lag an unpinned follower while the replacement is
pending. It never silently reads a different edition from the one it
promises offline. `pin remove` explicitly releases the named claim,
not the reader or another pin. No pin confirms a copy to Sam.

## Alternatives and costs

If Sam set the mode, Jo's bookmark could move or Maya could miss
updates. Asking again for each release would turn following into a
queue of approvals. Push notifications
could arrive sooner but would require reachable readers or a service
tracking them. Checking on use adds latency and Maya hears nothing
while away. Downloading all missed trees would make history convenient
but could block today's post on a vanished file from last month.
Retiring P1 first would save peak space at the risk of losing the only
offline copy.

## Compatibility and verification

Keep the [preview](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception)
public, disposable, in memory and limited to explicit numeric loopback.
Keep [versioned durable snapshot links](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
fixed and old citations byte-identical. Neither accepts U. No draft
promotion, cache import, migration on read or fallback. Only use
separately selected, qualified living formats. Check version, bounds,
canonical input and both client and owner policy **before lookup, dial
or reuse**. Reject unsupported living, mixed, private, secret-bearing
or Tor-only inputs without dialing or echoing them.

Require [current scoped contacts](./0021-scoped-peer-identities.md)
and [authenticated encrypted sessions](./0022-peer-session-authentication.md),
not preview connections. Isolate readers by collection, destination
and session window. Authorize evidence separately from objects. Recheck
admission, role, consent, exact resource and limits on every request,
stream and reuse, even for an anonymous reader. Deny out-of-scope
queries before lookup. Cancel on withdrawal, expiry or lost authority.
No discovery, redirects, broader access or automatic sharing. Preserve
[ADR 0032's approval gates](./0032-collective-0-1-acceptance.md#keep-the-old-links-closed).

### Measure a long absence

For [#524](https://github.com/timfpark/collective/issues/524) use opt-in
deterministic simulation, not a claim about users. Pair Jo fixed, Maya
following and a reference reader fetching every missed public tree.
Use the same required verification in each applicable arm. Only the
workload driver knows the true latest release.

- Combine #475 synthetic blogs and #455 absences of one day and 90 days
  with 1, 4 and 90 missed publications. Independently vary skipped
  private saves. Match input order, requested post, cache state, budgets,
  failures and seeds. Withhold an intermediate tree, latest root or
  proof separately. Inject stale, corrupt and conflicting updates, lost
  notices and a mid-read change.
- From first use on return measure success and time to the first verified
  requested page at the intended publication. Count stale fallback
  separately. Censor the median and 95th percentile below 50% and 95%
  success respectively. Record publications behind and time until the
  newest release is usable. Use #451 to count requests and wire bytes,
  separating proofs, content, retries and failures. Record reused
  bytes, peak temporary memory and retained
  bytes. Require zero update traffic for Jo, zero intermediate-only file
  objects for Maya and zero traffic attributable to private saves.
- Predeclare the primary comparison: 90 days, 90 releases, all available,
  follower versus fetching all. Require both to reach the current page
  and at least 5% median paired savings in total wire bytes. Use
  [ADR 0008's paired analysis](./0008-scorecard-for-evaluating-changes.md#paired-seed-policy-and-separating-signal-from-noise):
  at least 20 pairs per case, direct and simulated Tor separately, dual
  separately where applicable. Require the paired 95% bootstrap interval
  clear of zero and Wilcoxon `p < 0.05`. Replay a duplicate without
  counting it twice.

Record build, workload and policy fingerprints, ordered inputs, worst
seeds, regressions, failures and unsupported cases. Veto wrong bytes,
mixed roots, leaks, accepted corruption, rollback, lost pins, exceeded
budgets or replay drift on **any** seed. Missing or inconclusive evidence
means no win. Keep raw reports temporary, results advisory and locked
controls unchanged. No Holdout tuning or activation.

### Implementation handoff

Use the existing issues, not new prerequisites. After human review of
both [#510](https://github.com/timfpark/collective/issues/510) and #511,
require human triage of scope, tests, dependencies and priority. #528
through #539 remain unqueued proposals. Deliver fixed selection first.

| Work | Evidence to require |
| --- | --- |
| [#534](https://github.com/timfpark/collective/issues/534) | Round-trip U and F independently with [ADR 0038's link choices](./0038-link-targets.md#before-implementation). Keep B stable and R1 exact across P2. Reject mixed versions and attempts to follow F before dialing. |
| [#536](https://github.com/timfpark/collective/issues/536) | Bind a fixed reader only after verification. Exercise scripts, duplicate names, identical roots and interrupted joins. Refuse following until #537. |
| [#537](https://github.com/timfpark/collective/issues/537) | After #524, test pause, resume, delayed targets, recovery, concurrent reads and late replies after alias reuse. With [#567](https://github.com/timfpark/collective/issues/567)'s fixed retention control, interrupt rolling replacement on both sides of each flush. Check limits, shared bytes and independent pins after restart and reclamation. |
| [#538](https://github.com/timfpark/collective/issues/538) | Open one earlier publication with missing intermediate files. Check gaps, unavailable content and unchanged selection. Never expose local `history`. |
| [#539](https://github.com/timfpark/collective/issues/539) | Run the transcripts with installed clients and approved same-machine peers. Compare exact output and citations. Withdraw a separate owner's photo share without affecting the blog. Withdraw the blog and compare a fresh client with Jo offline after empty-cache restart. Count steps, requests, bytes, failures and resumptions. Keep the uncoached human exercise separate from process and simulation results. |
