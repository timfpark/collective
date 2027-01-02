---
title: Public releases and local draft history
description: How an author can publish two reviewed releases from four saves without identifying the drafts in between.
author: Collective contributors
ms.date: 2026-12-29
ms.topic: reference
keywords:
  - adr
  - publishing
  - privacy
  - history
estimated_reading_time: 14
subsystems:
  - Versioning
  - Storage
  - Spec
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0025](./0025-local-storage-and-crash-consistency.md);
amended 2027-01-01 by [ADR 0046](./0046-adaptive-public-filesystem.md)

**Publish a separate chain of public commits.** Sam saves four editions
but releases only the first and fourth. The second publication names the
first as its parent. Nothing in either publication says how many times
Sam saved, what he called those saves or how to find them.

**Review the whole change since the last publication.** Reuse the exact
file tree for identical public scope and encoding. For a private source,
a different selection or a different encoding, prepare and review a new
public tree. Offer a separate public title. If Sam leaves it blank for
the second release, readers see **Publication 2**, not a local note or
edition number.

**Scope.** [#510](https://github.com/timfpark/collective/issues/510)
covers one author releasing one saved selection at a time to a public,
plaintext collection. Signing does not start a share, donate space or
prove delivery. This design requires human merge. It assigns no format
identifiers, changes no protocol or command and authorizes no deployment.

## Four saves, two publications

These are **proposed interactions**, not commands for the
[preview](../../crates/collective-cli/docs/external/README.md).
[#508](https://github.com/timfpark/collective/issues/508) owns the wording.
Use the [M3 example](./0032-collective-0-1-acceptance.md#m3-my-publication)
from [#553](https://github.com/timfpark/collective/issues/553). Sam
saves `web/` privately. Only `blog/` will be public, not its sibling
`other.txt` or the excluded `scratch.txt`. The review stays on Sam's
computer. `B` stands for the verified collection identity. Each file
ends in a newline. `<empty>` means Sam presses Return.

```text
Sam   collective commit "First"                         -> E1 saved here
Sam   collective publish --edition 1
      Bind this folder's blog/ to new collection B as publisher? [y/N] y
      Public, copyable by anyone. First publication of blog/:
      index.html (Index, 6 B), posts/, posts/hello-world.html (Hello, 6 B)
      Public title (optional): <empty>
      Readers see: Publication 1
      Sign this release for B? [y/N] y
      Signed here. Delivery not confirmed. Serving nothing.

      Add blog/next.html (Next) and blog/draft.html (Draft).
Sam   collective commit "Private note two"              -> E2 saved here
      Remove blog/draft.html.
Sam   collective commit "Private note three"            -> E3 saved here
      Change the post to Hello again.
Sam   collective commit "Correction"                    -> E4 saved here
      Edit the working post to Pending without saving an edition.
Sam   collective publish --edition 4
      B | public, copyable by anyone | blog/ since Publication 1
      Add next.html (Next, 5 B). Include this new file? [y/N] y
      Change posts/hello-world.html (Hello -> Hello again, 6 B -> 12 B).
      Keep index.html (6 B) and posts/. No removals.
```

Two possible finishes to **that same review**, not two updates:

```text
      Public title (optional): A trip to the coast
      Readers see: Publication 2: A trip to the coast
      Sign this release for B? [y/N]

or    Public title (optional): <empty>
      Readers see: Publication 2
      Sign this release for B? [y/N] y
      Signed here. Delivery not confirmed. Serving nothing.
```

The example takes the second choice. `next.html` is new to readers even
if Sam last edited only the post. Declining its disclosure stops the
release; Sam can prepare a different edition. Never silently omit it.
Neither the removed draft nor the unsaved edit appears in the comparison.
Show every included name, kind, size and public metadata field, the bytes
to be disclosed and all additions, replacements and removals. Compare
against the last **signed** release even if nobody confirmed delivery.
If tree and public metadata are unchanged, report no change.

## How the two histories relate

A **content identifier (CID)** names exact stored bytes. A commit's
visible links tell a host which objects it must keep. Its payload also
mentions its parents. Even in the public-only baseline, advertising
Sam's fourth local commit would reveal the third commit's CID inside
the payload. Refusing to serve the parent cannot hide its name.
Stripping the note or parent in transit would invalidate the CID.
An encrypted local commit is not a public release either.

Here `E` is a local label, `C` a local commit, `S` the saved directory,
`P` a public commit and `R` the public directory. A vertical arrow is
the **only required link** of each commit. A dotted arrow is a parent
mention, not a link.

```text
Protected account                       Public collection B

 E4      E3      E2      E1              Publication 2    Publication 1
 C4 ...> C3 ...> C2 ...> C1                    P2 ...........> P1
 |       |       |       |                     |               |
 v       v       v       v                     v               v
 S4      S3      S2      S1                    R2              R1
 whole web/                                    blog/ files only
```

The folder keeps one history. `C1` has no parent. Each later `C` names
the preceding local commit by bare CID in its payload, alongside its
own note and reference to `S`. A keyed reference belongs only inside
encrypted content, never in a visible link. Keep the labels, folder
**tip** (newest save, `C4`) and associations `E1 -> P1`, `E4 -> P2` in
protected account records outside both trees. No public back pointer.

### Select the files once

Resolve the saved label, source commit, root and exact subtree locally,
never from the live folder, an earlier preview or a reader cache. Check
each object's raw bytes against its CID **before** parsing. The
application verifies access, schemas, paths, included metadata, bytes
and required children against visible links. Blind storage and transfer
need only bare CIDs, links and opaque bytes
([ADR 0003](./0003-storage-objects-and-application-entities.md)).

- For an already public directory with exactly the approved scope,
  layout and encoding, reuse its root CID and all immutable bytes.
  A new release does not require a new copy of an unchanged file.
- Otherwise require the offline **public projection** in
  [#564](https://github.com/timfpark/collective/issues/564) under
  [#540](https://github.com/timfpark/collective/issues/540). Read with
  authority, then use the approved public filesystem writer on just the
  selected files. Do not strip a key, relabel a private CID or copy a
  containing directory. Preserve the encrypted originals. Preparation
  grants no permission to sign or serve.

For the same final paths, kinds, bytes and included metadata under one
public layout and encoding, require the **same root and complete reachable
CID-to-byte map**, including interior nodes, as a clean import of those
files alone. Do not compare commit IDs or randomized private ciphertext.
Equal file bytes inside and outside the selection do not authorize the
other path. A file in the approved tree is public regardless of when
Sam first saved it.

### Write only public fields

Use [public history v1](../../spec/formats/public-history-v1.md#commit)
on a separate public tip. `Public` is a tagged reference to a required
unencrypted object. `Bare` is a parent tag and CID without a key.
These are the complete commit fields after the schema prefix:

| Commit | Visible `links` | `data_root` | `parents` | Time | `message` | Author |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | `[R1]` | `Public(R1)` | `[]` | absent | `""` | absent |
| P2 | `[R2]` | `Public(R2)` | `[Bare(P1)]` | absent | `""` | absent |

Write the actual parent count and both mandatory absent flags. The
only message is Sam's separately entered public title, 0 to 4,096 UTF-8
bytes preserved exactly. Blank means zero bytes. Readers display
`Publication <n>` using the verified public number, not a generated
message. Entering a title changes `P2.message`, hence P2's CID and the
signed target, not R2. No additional title, counter, signature or source
field. This linear writer does not change the v1 reader's acceptance of
up to 16 parents.

Omit the archive by default. An explicitly reviewed public
[`HistoryIndex`](../../spec/formats/public-history-v1.md#historyindex)
can retain a window of verified releases from B. For example:

```text
I1: entries=[Public(P1)]  prev_index=absent      links=[P1]
I2: entries=[Public(P2)]  prev_index=Public(I1)  links=sort(P2,I1)
```

Each page has 1 to 1,024 distinct entries in writer order. Link exactly
those bare CIDs and the optional previous page, sorted. Name I2 in the
signed pointer's optional `history_index`, never in P2 or R2. An index
does not establish ancestry or authority. Report a missing parent as
a gap and a bounded walk cut short as incomplete. Neither an archive
boundary nor a gap proves there was no earlier release.

## Who can sign, and what advances?

At first publication show the account, folder, selection, destination
identity, signing role and recovery arrangement. Require separate
confirmation of the binding and of the release and audience. `create`,
`commit`, `join`, a copied folder and a link confer no authority.

Use [ADR 0013's two tiers](./0013-commit-history-edition-chaining-and-mutable-heads.md#two-tier-key-hierarchy-policyrecord-policyendorsement-and-signedhead).
For a new destination derive `CollectionId` from a domain-separated hash
of the exact initial `PolicyRecord` bytes, including a fresh random salt,
not from the directory, peer or display name. Choose one daily publisher
and two separate governance keys, one kept offline. Either governance
key can authorize the next policy by signing a detached
`PolicyEndorsement`. For an existing destination verify the identity,
policy chain and current signing right before binding. Never turn
failure to reopen B into creation of a new collection.

Keep governance, publishing, optional authorship, peer authentication,
content access and account storage keys separate. Use protected key
providers, not secrets in arguments, links, replies or logs. On wrong
account, locked provider or key loss, stop. Restore verified protected
state and reconcile newer rollback limits before writing. Governance
can replace a lost publisher in a new **epoch** (the period covered by
one policy). Two valid competing policies freeze updates. Without enough
governance keys to recover, a new identity needs explicit setup and a
new link; it cannot take over B.

Three independent numbers matter:

| Meaning | What advances it | Example |
| --- | --- | --- |
| Folder edition | A successful local save, never renumbered. Private to Sam. | E1, E2, E3, E4 |
| Publication number | First public commit is 1. Each accepted direct public successor adds one. | P1, P2 |
| Signed head position `(policy_seq, seq)` | A policy change starts a new epoch; each signed update within it advances `seq`. | `(0,1)` for P1, `(0,2)` for P2 |

The **head** is the publisher's signed pointer, not a commit. Require
[#528](https://github.com/timfpark/collective/issues/528) to bind the
publication number `n` to the collection and target in the future signed
body and its hash. This is **not** a field of today's draft head or v1
commit. In this example both future `SignedHead` bodies bind the head
version, `collection_id=B` and the initial `policy_cid`. `history_index`,
`issued_at` and `valid_until` are absent. Publisher signatures cover
the complete body:

```text
    (policy_seq, seq)    n    target_cid   prev_head_hash
H1       (0, 1)          1        P1       absent
H2       (0, 2)          2        P2       hash(body(H1))
```

Check continuity against verified public predecessors. A refresh
of P1 at `(0,2)` would leave the number at 1. P2 would then use `(0,3)`
and the refresh's hash, still with parent P1. Rotation does not reset
the public number. Never infer it from `seq`, a window length or a
local label. Missing required evidence is a gap, not a guessed number.

## Install exactly one successor

Today's draft [`Host::publish_head`](../../crates/collective-host/src/collection/publish.rs)
accepts an already signed head. It checks the exact pending target,
walks ancestry locally and consumes the pending entry while installing
the head. Keep those checks. Change **which tip** is pending for this
operation. Do not overwrite the folder tip or append the recovery
record in a second transaction.

1. **Prepare offline.** Bind the review to an operation, owner, folder
   key and binding revision, saved base and folder tip, chosen edition
   and commit CID, source root, selection, public root, encoding, title,
   archive, audience, B, signer, policy, expected head position and hash,
   previous public commit and number. Check the whole comparison locally.
   No signing, listener or outgoing request. Any change voids consent.
2. **Refresh before signing.** After confirmation verify current scoped
   policies, endorsements and heads outside the write gate. Verify genesis,
   each consecutive policy's pinned format and predecessor CID, the prior
   governance quorum and the accepted branch. Check publisher authority,
   rollback limits and all conflict evidence. A new collection starts
   with verified genesis and no head. If required refresh is unavailable,
   keep the save and ask Sam to reconnect and review. M3 uses test
   doubles for peer operations, not a waiver of these checks.
3. **Reserve under the exclusive owner's write gate.** The one process
   holding the store lock serializes local writers. Reload and compare
   all reviewed state, including expected absence on first use. Recheck
   authority and the verified inputs. Reserve logical and physical space
   without evicting pinned (protected) objects. Stage verified children
   before parents. Record the pending public commit under a disjoint
   `tip_key` for B and this operation in `collection.local_commits`,
   never the stable folder key. Durably reserve one exact body per
   position before signing. Staging activates no binding or release.
4. **Check the successor and sign once.** In the same epoch require
   exactly the latest verified sequence plus one. A new epoch starts at
   `min_head_seq` over the last clean readable head on the accepted branch.
   Require its exact predecessor body hash under the active policy, or
   absence only at the start. Never wrap a counter or skip an unresolved
   head. Require the pending `commit_cid` to equal `target_cid` and the
   verified release CID, with `envelope_cid=None`. Check the reviewed
   root and walk public ancestry locally. P1 must have no parent; P2
   must have exactly `Bare(P1)`, not merely some path to P1. No tip-free
   heartbeat shortcut for new releases. Verify the resulting signatures
   and repeat the host checks under the permit before installation.
5. **Commit together.** In one [recoverable generation](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome)
   install the binding, objects, policy proofs, signed head, verified
   floor and readable pointer, public number, independent pins, private
   source mapping, usage and operation-bound result with delivery
   unconfirmed. Consume only the matching release tip. Keep the gate
   through `LocalStore::flush` or isolation of a failed batch. Acknowledge
   only after a successful barrier. Release the gate before any separately
   authorized announcement. Never hold the permit across peer calls.

Keep every local save, its label, pending work and the working files
unchanged. Pin each retained publication and its proofs independently:
P2 does not retain P1. Charge each shared CID once per store. Reclaim
only after the last retention obligation ends. Retirement cannot change
the bytes identified by an old citation or guarantee their availability.

### Failure traces to require

| Event | Result |
| --- | --- |
| Decline, end of input, cancellation before signing, missing key or file, unverifiable comparison or full disk | No publication or offer. Consume no number. Clean up only this operation's staging. Do not infer a deletion. |
| Another save changes the base, two first bindings race, or another publisher advances P1 during review | Only one matching transition can win locally. Reject the stale proposal before signing. Show the new base and require a fresh comparison, never force or silently rebase. |
| Policy changes, signer revoked, proof missing, rollback or competing heads | Stop. Preserve the last readable edition and verified evidence. Merge signatures for identical bodies, not distinct candidates. Apply ADR 0013's fork, conflict and signing-key quarantine rules; no automatic winner. |
| Crash or cancellation during signing, installation or an uncertain flush | Under exclusive recovery verify the authenticated decision, pins and promised graph. Re-establish the barrier. Recover old or complete new, including first binding. If the signing or storage outcome is unknown, report `OutcomeUnknown`. Block reuse, writes, reclamation and delivery pending recovery. Never sign again to find out. |
| Flush succeeded but Sam's reply was lost | Check for a durable result before treating a retry as a new request. Match the operation, reviewed base and exact body. Return the same P2 without signing, advancing or sending again. Reject a changed request under that operation. |
| Announcement fails or its reply is lost after flush | Keep P2. Report `Signed here. Delivery not confirmed.` Retry only authorized delivery of those same bytes after rechecking authority. No new release, rollback or inferred copy. |

## Who can fetch what?

The stable, key-free **collection link** U in the `collective://collection/`
family identifies B across releases. Its versioned introduction helps
find a server. Verify publisher authority independently of that server.
The **exact files link** F names a verified public directory, for example
`collective://public/<R1>?v=<version>` with no peer hint for local use.
It never follows B. A commit citation also identifies the public title
and parent. Neither a root nor an alias identifies a unique collection.

Publishing grants no listener. Separately confirm one foreground share:
display the release, exact files, proof set, audience, network exposure,
owner and lifetime. Grant only the approved public policy, endorsements,
head evidence, P and its verified tree. A public parent mention does not
grant its bytes, its files, an archive or the next release. Deny even
presence queries outside that set **before** store lookup, including
known CIDs from another share or cache. No general inventory.

**No private references, even in payloads, indexes, proofs, links,
errors, replies or receipts.** Exclude private object CIDs and ciphertext,
draft-only bytes and IDs, unselected paths, local notes, pointers into
local history, save numbers and counts, local operation IDs and secrets.
Use only public references and verification keys.

Count distinct other peers'
authenticated flush confirmations for the exact head hash and target
separately from changed bytes. Only a verified durable flush of the
entire named edition confirms a complete copy. A hint, read, local pin
or simulated delivery confirms none.

In the **future M6 walkthrough**, pause after P1. Sam confirms sharing
P1. Maya follows U. Jo resolves the same U once and separately retains
P1. Sam withdraws that share, signs P2 and confirms sharing P2. Maya's
`latest_verified_head` raises the rollback floor, but
`active_readable_head` stays on P1 until the authorized target and
directory verify. Never switch an in-flight read. Maya then opens
`blog/posts/hello-world.html` as `Hello again`. Jo still opens `Hello`
by F with zero update requests. Withdrawing a photo share under another
owner stops only that share, not the blog. This needs no simultaneous
shares under one owner. No reader choice expands Sam's grant, starts
hosting or subscribes anyone else.

## Alternatives and costs

Filtering a history listing leaves the local parent in the bytes.
Publishing every intermediate commit makes even the number of saves
public. Starting a parentless commit each time or pointing the head
directly at a directory loses verifiable continuity and bypasses the
successor contract. Copying the whole tree into a release-specific
format wastes storage and changes citations. A separate chain costs a
commit, proof and protected bookkeeping per release, plus a second tree
where private and public encodings differ. It allows independent review,
retention and reuse without a second filesystem format.

### Test the boundary before building on it

For [#525](https://github.com/timfpark/collective/issues/525) use only
synthetic data in deterministic simulation. Compare with a public-only
publisher of the same releases, titles, policy, proofs and retention
but no intervening saves. Add a **negative control** that publishes a
local note and `Bare(C3)` in a plaintext commit linking only the approved
root. The audit must detect both leaks even if C3 cannot be fetched.
Inspect raw and decoded records, labels, walks,
receipts and actual responses to known-ID requests. Readers may infer
changes from approved content, equality, sizes and timing. This is not
anonymity or redaction of text Sam chose to publish.

Use #475 blogs with zero, two and 100 skipped saves, removed additions,
corrections, shared files, equal final trees via different edits and
different reader retention. Pair requests, budgets, cache state, failure
schedule and seeds. Predeclare these limits **per run**, not averages:

| Measure | Acceptable cost relative to the public-only control |
| --- | --- |
| Disclosure | Zero private-only markers, identifiers or successful out-of-scope probes. No public count or gap attributable to local saves. |
| Storage (#449) | Zero extra public content or history objects. Allow at most 8 KiB extra logical publisher metadata per release for the private mapping and outcome, plus 8 KiB for one outstanding reservation. No list growing with skipped saves. |
| Traffic (#451) | Zero extra public bytes or requests per release or catch-up for skipped saves, including retries. No transfer of intermediate file trees to verify an update. |
| Recovery | At most one extra reservation flush per release and one local verification pass over the interrupted release and required proofs beyond ordinary store recovery. Zero peer calls, skipped-tree walks, duplicate signatures or lost acknowledged releases. |

Count shared CIDs once. Report private retention and projection costs
separately **and** in total space, peak staging, retained byte-time,
retirement and reclamation. Reconcile sender and interface bytes,
including failed attempts. Report replay work and recovery reads and
time. Veto any leak, missed control, wrong bytes, accepted corruption,
lost pin, exceeded budget or replay drift.

Use at least 20 paired seeds per case, direct and simulated Tor separately
(dual separately if applicable). Replay a duplicate without counting it.
Record build, workload and policy fingerprints and ordered inputs. Under
[ADR 0008](./0008-scorecard-for-evaluating-changes.md#paired-seed-policy-and-separating-signal-from-noise),
claim a gain only for a median improvement of at least 5% with the paired
95% bootstrap interval clear of zero and Wilcoxon `p < 0.05`. Report
worst seeds, regressions, unsupported cases and inconclusive outcomes.
This is proposed advisory evidence, not a result or a baseline change.

## Compatibility and handoff

Keep [public object v1](../../spec/formats/public-object-v1.md) (SHA-256,
no compression or encryption) and public history v1 frozen. Keep their
readers, vectors and old citations. The
[collection ID, endorsements and heads](../../spec/formats/draft-collection-v0.md),
[policy](../../spec/formats/draft-namespaced-policy-record-v0.md) and
[conflict records](../../spec/formats/draft-collection-conflict-v0.md)
are simulation drafts. Never promote a draft, import a preview cache,
reinterpret a citation or fall back to another profile.

- **Files and protection.** [ADR 0046](./0046-adaptive-public-filesystem.md)
  resolves the layout choice in [#218](https://github.com/timfpark/collective/issues/218)
  only. Still require specification and
  vectors (#350), implementation (#351) and independent freeze (#352).
  [#330](https://github.com/timfpark/collective/issues/330) supplies the
  expected-base save, not publication. Require the protected account
  owner (#385), encrypted records, blinded lookup names and protected
  staging and recovery under
  [ADR 0026](./0026-local-store-protection.md) and
  [ADR 0031](./0031-select-sqlite-wal-for-local-storage.md).
  Public-only tests cannot replace #546, #547 and #564 for M3.
- **Records.** #528 specifies bounded, versioned bytes, signing inputs,
  ordering and failures. [#529](https://github.com/timfpark/collective/issues/529)
  checks exact IDs, signatures, fields, links and first failures with
  Rust and an independent second-language verifier built from the spec
  alone. Include valid, boundary, malformed, altered, replay, gap,
  stale-policy and conflict cases. Repeat on exact final bytes before
  human-reviewed freeze under
  [ADR 0004](./0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data).
  Ship readers before writers.
- **One publication at a time.** [#530](https://github.com/timfpark/collective/issues/530)
  owns binding and recovery. After review of #525,
  [#531](https://github.com/timfpark/collective/issues/531) builds the
  release, [#532](https://github.com/timfpark/collective/issues/532)
  reviews it and [#533](https://github.com/timfpark/collective/issues/533)
  tests the transition and failure traces. Restart and independently
  verify exactly two authorized releases, all four local saves, no
  listener and no confirmed remote copies.
- **Delivery.** #357 and #361 stay fixed directory reads and confirmed
  tree-only shares. Refuse a private edition, never convert implicitly.
  [#534](https://github.com/timfpark/collective/issues/534) owns both
  link choices; [#535](https://github.com/timfpark/collective/issues/535)
  needs bounded non-draft object and evidence operations (#554, #555),
  an authenticated encrypted session and verified introduction (#556,
  #557). Start on explicit same-machine loopback only. Under
  [ADR 0021](./0021-scoped-peer-identities.md) and
  [ADR 0022](./0022-peer-session-authentication.md), check route and
  mode before dialing, then admission, role, exact grant and limits on
  every request, stream and reuse. Cancel affected work on withdrawal,
  expiry, authority loss or owner exit. Restart restores no consent.

The preview stays public, disposable, in memory and on explicit loopback
only. Reject private, Tor-only and living links there before dialing.
Any wider prototype needs separate human amendments to
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md) and
[ADR 0027](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
and [ADR 0032's gates](./0032-collective-0-1-acceptance.md#keep-the-old-links-closed).
Leave reader policy and any [ADR 0028](./0028-browsing-joined-collections.md)
amendment to [#511](https://github.com/timfpark/collective/issues/511).

**#528 through #539 remain unqueued proposals.** Require affirmative
human review of both #510 and #511, then human triage of scope, tests,
dependencies and priority for #528 through #536 (prototype, fixed first)
and #537 through #539 (M6, including the
[two-reader walkthrough, #539](https://github.com/timfpark/collective/issues/539)).
Missing or inconclusive evidence means stop, not approval.
