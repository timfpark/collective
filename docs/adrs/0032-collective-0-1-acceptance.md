---
title: Collective 0.1 and the two-computer acceptance contract
description: What Sam and Maya must demonstrate with one blog, two clean computers and one collection URL.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - prototype
  - publishing
  - offline reading
  - compatibility
estimated_reading_time: 12
subsystems:
  - CLI
  - Storage
  - Versioning
  - Filesystem
  - Networking
  - Docs
---

## Decision summary

Status: Accepted; amended 2026-12-30 by [ADR 0038](./0038-link-targets.md);
amended 2026-12-31 by
[ADR 0044](./0044-defer-newcomer-trial-from-filesystem-gate.md);
amended 2027-01-01 by [ADR 0046](./0046-adaptive-public-filesystem.md);
amended 2027-01-01 by [ADR 0050](./0050-resuming-local-saves.md) (proposed)

**The test for Collective 0.1 ends with an offline read.** Sam saves
privately, publishes only the blog he reviewed and separately offers
that release. On a clean second computer Maya installs `collective`,
receives one collection URL, verifies `blog/posts/hello-world.html` and
explicitly keeps the edition. Sam stops sharing and disconnects. Maya
restarts offline and opens the same bytes by their original citation.

**M5 is the first end-to-end demonstration, not a general release.**
Require one author, one collection, one confirmed public share and one
consenting reader with a direct route to the author. Use synthetic files
on two physical computers. Neither a copied database nor a successful
connection demonstrates this handoff.

**Scope.** [#553](https://github.com/timfpark/collective/issues/553)
sets the acceptance criteria only. It records no passes, selects no
algorithms and amends no earlier decision. Human review of this record
does not authorize a lab, a new link, a listener or deployment.

*ADR 0038 names the reader's exact citation `link --snapshot`. The
handoff still transfers only the collection link. Maya derives the
snapshot citation locally.*

*ADR 0044 decouples the five-newcomer loopback preview trial (#209)
from #218 and defers it to M2. All filesystem simulation,
history-independence, hardware cold-read (#634) and human-approval gates
on #218 remain unchanged.*

*ADR 0050 proposes testing whether Sam can build on a recovered edition
in a new working copy at M7. M2 still checks the saved folder binding
and reads both editions without needing a writable folder.*

## Five different receipts

An **edition** is a local save. A **publication** is an authorized
statement of which public edition a collection offers. A **share** is
permission for this computer to answer requests. Sam can withdraw the
share without changing either history. Maya can leave without giving up
a copy she chose to keep.

| Receipt | What the user can rely on | What it does not prove |
| --- | --- | --- |
| Saved here | The reviewed files, history entry, folder state and pin (protection against eviction) have been flushed to disk and can recover together. | Publication or another copy. |
| Signed here | The authorized publisher recorded one verified successor durably for this collection. Report `Delivery not confirmed` without separate evidence. | Announcement, serving or receipt by a peer. |
| Shared | The named foreground owner is accepting reads of exactly the confirmed release for the displayed audience and lifetime. | That anyone fetched it, or that the next release is shared. |
| Verified read | The entire file matches the path under one verified directory root. For a publication, the reader also verified the publisher's authority over that root. | A complete or lasting local copy. |
| Retained here | After consent and a space check, every required object, reference and proof for that edition, its protected metadata and pin are verified and flushed locally. | An archive of other versions, permission to serve or a backup receipt for Sam. |

Report announcements separately. Count a remote copy only on evidence
that a distinct peer verified and flushed **the entire named edition**.
A receipt for the signed pointer (the **head**) or just the changed
objects covers only those bytes. Never infer delivery from a timeout.

## The acceptance transcript

These are **proposed interactions**, not commands to try in the
[current preview](../../crates/collective-cli/docs/external/README.md).
[#508](https://github.com/timfpark/collective/issues/508) owns the wording.
Use the installed command-line interface (CLI) in fresh accounts.
Explicitly initialize protected storage and confirm each review unless
shown otherwise. For M4 through M6, each participant selects the approved
mode and runs `collective host` in a separate foreground terminal before
sharing or joining. Starting it opens no peer listener. `->` shows an
expected observation. On standard output `open` writes only verified
file bytes and `link` only the requested link. Send notices, prompts
and errors to standard error.

Start each case in a fresh `web/` folder. Give `blog/index.html` the text
`Index`, `blog/posts/hello-world.html` the text `Hello`, `other.txt`
the marker `Private` and `scratch.txt` the marker `Excluded`. Each text
value here includes one final newline. Only `blog/` will be public.
`E1` means local edition 1 and `P1` means public release 1. Neither is
a **content identifier (CID)**, which names exact stored bytes.

### M1: My collection

Use only synthetic, public-safe inputs for the early public baseline.
Stay offline without a host.

```text
Sam   collective create --exclude scratch.txt
Sam   collective commit "First"                  -> E1 saved here
      Change the post to Hello again. Enter blog/posts.
Sam   collective status                          -> post changed
Sam   collective commit "Correction"             -> E2 saved here
      Exit every process. Return to web/. Change the post to Pending.
Sam   collective history                         -> 2 Correction, 1 First
Sam   collective open --edition 1 blog/posts/hello-world.html -> Hello
Sam   collective open --edition 2 blog/posts/hello-world.html -> Hello again
Sam   collective status                          -> Pending still unsaved
```

The CLI team records exact bytes, labels, exclusions, unchanged working
files and zero peer calls, listeners and donation in
[#358](https://github.com/timfpark/collective/issues/358).
Storage tests [#359](https://github.com/timfpark/collective/issues/359)
race two saves against one base and interrupt writes before and after
the barrier, including a lost reply. At most one wins. Recover the old
or complete new state exactly once, never lose an acknowledged save and
block writes on uncertainty. Process exit is not a power cut.

### M2: My protected collection

Repeat M1 with private saves by default. Include the approved compressible
text and already dense test files from #546 in both editions. Record
their input digests and verify automatic compression of the first and
the decision to skip the second.

```text
Sam   collective backup                          -> protected snapshot
      Shut down the source. Take the archive and separate recovery
      material to a clean authorized device. Keep both devices offline.
Sam   collective restore                         -> new protected store
      Close and reopen. Check the recovered folder binding and history.
Sam   collective open --edition 1 blog/posts/hello-world.html -> Hello
Sam   collective open --edition 2 blog/posts/hello-world.html -> Hello again
```

After [#546](https://github.com/timfpark/collective/issues/546) qualifies
the formats, [#547](https://github.com/timfpark/collective/issues/547)
owns private saves. Require actual fresh-device evidence from
[#563](https://github.com/timfpark/collective/issues/563), not a second
login. Use [verified restore](./0026-local-store-protection.md#losing-a-machine-or-changing-a-key)
and recover content access separately from the new local storage key. Check
both labels and every file byte without the old key service, peer traffic
or overwriting working files. Holding the encrypted backup alone must not
grant read access. Wrong or missing credentials and an incomplete backup
must fail without replacing either store.

### M3: My publication

Run M1's `create` privately. Approve the publisher identity and its
binding to the intended collection separately from choosing the public
audience. In every publication below select only the saved `blog/`.

```text
Sam   collective commit "First"                  -> E1
Sam   collective publish --edition 1             -> P1 signed here
      Add blog/next.html (Next) and blog/draft.html (Draft).
Sam   collective commit "Private note two"       -> E2
      Remove blog/draft.html.
Sam   collective commit "Private note three"     -> E3
      Change the post to Hello again.
Sam   collective commit "Correction"             -> E4
      Change the working post to Pending.
Sam   collective publish --edition 4             -> P2 signed here
      Restart. Delivery not confirmed. Serving nothing.
```

Review the whole first tree, then all disclosures since **P1**, including
`next.html` even though E4 did not change it. Require explicit approval
of that file. The **public projection**
[#564](https://github.com/timfpark/collective/issues/564) must build a
new key-free plaintext tree from just the approved files. Match the root
and every reachable byte of a clean public import. Reuse a root only for
identical already-public scope and encoding. Preserve private originals.

For [#533](https://github.com/timfpark/collective/issues/533), reopen
exactly two authorized releases. Use the independent verifier from #529
to check their contents and public ancestry. P2 refers to P1, not E3.
Inspect links, payloads, indexes, replies and receipts: **zero** private
or excluded paths, draft-only bytes, local notes, local numbering,
private CIDs, parent pointers into local history, credentials or pending
edits. Require
[#525](https://github.com/timfpark/collective/issues/525) to detect a
deliberately disclosing control. Recheck the policy, authority, reviewed
inputs and expected predecessor before signing. Stop on any change or
conflict. A lost reply must not sign twice. Simulated delivery counts
as no confirmed copies.

### M4: Your collection on my computer

Use two clean operating-system accounts on one machine. Use authenticated,
encrypted loopback (connections confined to that machine), not the
preview. Repeat M1 privately. Apply M3's review to `blog/` in E2 alone
for this collection's first release. Leave `Pending` unsaved. Name the
share `blog`.

```text
Sam   collective publish --edition 2             -> P1 signed here
Sam   collective share --publication 1           -> decline; no listener
Sam   collective share --publication 1           -> confirm; shared
Sam   collective link blog                       -> U
Maya  collective join --fixed '<U>'              -> blog at verified root R
Maya  collective ls blog                         -> index.html, posts/
Maya  collective open blog/posts/hello-world.html -> Hello again
Maya  collective link --snapshot blog            -> F
Sam   collective unshare blog                    -> fresh fetch fails
```

Transfer **only U**, the stable collection URL. Maya derives **F**, an
immutable citation for directory R without a peer hint, from the verified
result (#534). `blog` is her local name for R, not part of the path inside
it. No copied store, cache, contact list, credential, installed test trust
root or second token. Joining never publishes, serves or donates.

[#536](https://github.com/timfpark/collective/issues/536) owns this
installed-client proof. Check publisher and root before binding the name.
Compare the exact output with Sam's reviewed post. Test a wrong server,
a missing name proved by a verified directory and a listed but unavailable
file. Failures yield no file bytes. Withdrawal stops even a new, uncached
client; it neither deletes the edition nor recalls earlier reads.

### M5: Your collection on your computer

Only after M1 through M4, including the restore, and the
[separate approvals below](#who-can-authorize-a-run), have two people
install the reviewed packages on two clean physical computers. Repeat
Sam's M4 steps through U, including private creation, correction, restart,
declined offer and one confirmed share. Use only the approved direct route.
Maya starts with an empty account and receives only U.

```text
Maya  collective join --fixed '<U>'               -> blog at R
Maya  collective ls blog                          -> index.html, posts/
Maya  collective open blog/posts/hello-world.html -> Hello again
Maya  collective link --snapshot blog             -> F
Maya  collective pin add blog                     -> review R, cost; confirm
                                                  -> R retained here
Sam   collective unshare blog                     -> uncached fetch fails
Sam   collective stop
      Disconnect Sam's computer.
Maya  collective leave blog
Maya  collective stop
      Disconnect Maya. Restart with an empty reader cache.
Maya  collective open '<F>' posts/hello-world.html -> Hello again
Maya  collective open '<F>' index.html             -> Index
```

[#567](https://github.com/timfpark/collective/issues/567) owns retention.
Resolve the selection once. A new publication cannot move the pin. On
cancellation, corruption, missing data, insufficient space or uncertain
flush, never claim completeness or evict a prior pin. Release a pin only
by separate choice. Test withdrawal with a fresh client, not Maya's
retained copy. The human facilitator for
[#569](https://github.com/timfpark/collective/issues/569) compares both
offline reads, including the previously unopened index, with the original
digests and citation. Require zero offline peer requests, no reader
listener and 0 B donated throughout.

### M6: A living collection

Use independent accounts on one machine. Pause M3 after signing P1.
Sam confirms a share of P1 as in M4. Both readers receive the same U.
Jo retains P1 so availability does not depend on continued serving.

```text
Jo    collective join --fixed '<U>'              -> P1
Jo    collective link --snapshot blog            -> F
Jo    collective pin add blog                    -> confirm P1
Maya  collective join --follow '<U>'             -> P1
Maya  collective open blog/posts/hello-world.html -> Hello
      Sam withdraws P1, completes M3 and confirms sharing P2.
      Deliver the signed update but delay the new root.
Maya  collective open blog/posts/hello-world.html -> Hello
      Make the root available. Check again in the foreground.
Maya  collective open blog/posts/hello-world.html -> Hello again
Jo    collective open blog/posts/hello-world.html -> Hello
Maya  collective unfollow blog                   -> stays on P2
```

[#539](https://github.com/timfpark/collective/issues/539) verifies the
old citation and zero subscription traffic for Jo. Maya advances only
after verifying authority and a readable target, never mid-read. Keep
the prior readable version and report gaps, staleness or conflicts.
Repeat with Maya offline for P2. On return, verify P3 and the intervening
proofs without downloading P2's file tree. Keep
[#524](https://github.com/timfpark/collective/issues/524)'s measured
catch-up costs separate from user observations.

### M7: Readable in the future

After the two-computer and two-reader proofs, use a real older package N
and a distinct newer candidate. Keep the publisher disconnected.

```text
N     Save the M3 fixture, both releases and their citations. Close.
N+1   Restore on a clean device under fresh local protection. Stay offline.
N+1   collective open '<P1-snapshot-link>' posts/hello-world.html -> Hello
N+1   collective open '<P2-snapshot-link>' posts/hello-world.html -> Hello again
      Check the saved binding. Confirm a new working copy from E4.
      Change the post to New and review it.
N+1   collective commit "New edition"            -> E5 saved here
      Restart offline.
N+1   collective open --edition 5 blog/posts/hello-world.html -> New
N+1   collective open --edition 4 blog/posts/hello-world.html -> Hello again
N+1   collective open '<P1-snapshot-link>' posts/hello-world.html -> Hello
N+1   collective open '<P2-snapshot-link>' posts/hello-world.html -> Hello again
```

Under [ADR 0050's proposed test](./0050-resuming-local-saves.md#sams-first-save-after-recovery),
verify that the new folder has its own identity and that E5's sole
parent is the exact local commit for E4, not P2. Reopen all four earlier
editions and both public citations unchanged. Repeat with two copies
making different saves from E4. Both must survive without either
overwriting the other. A read-only restore or a new history starting
at edition 1 cannot pass. Keep M7 open until demonstrated.

[#570](https://github.com/timfpark/collective/issues/570) preserves the
original raw objects, policies, signed releases, fixed and living links,
versioned manifest and expected bytes, with recovery material protected
separately. Never regenerate old fixtures with the new writer. For
[#571](https://github.com/timfpark/collective/issues/571) a human checks
all supported versions, including public v1, compressed, skipped and
encrypted inputs, against an independent reader. Require unchanged CIDs
and bytes, zero requests and explicit failures for damage, unsupported
versions and wrong keys. Record the build matrix and sign-off each
release. A first corpus seeds the next test; a prototype rehearsal is
not a prior public release. A same-build round trip cannot pass.

## What can block a milestone?

### Protect the source and qualify the bytes

Use [one recoverable save](./0025-local-storage-and-crash-consistency.md)
and [protected account storage](./0026-local-store-protection.md) even
for the public baseline. Stop on uncertain ownership or unavailable keys.
Never substitute memory, plaintext or a replacement key. This protects
the store, not the ordinary working files. It cannot replace private
object protection or an encrypted connection.

Under [#540](https://github.com/timfpark/collective/issues/540), require
positive profile review [#545](https://github.com/timfpark/collective/issues/545)
before qualifying adaptive lossless compression and safe skips
[#560](https://github.com/timfpark/collective/issues/560), authenticated
private objects [#561](https://github.com/timfpark/collective/issues/561)
and recipient access [#562](https://github.com/timfpark/collective/issues/562)
together in #546. Compress before encryption, authenticate before bounded
decompression. Public-only experiments cannot pass M2 or substitute for
private authoring and explicit public projection in M3 through M5.

The [frozen public core](../../spec/README.md#check-the-frozen-public-formats)
does not freeze filesystem, collection or private formats. For each new
durable version require [ADR 0004](./0004-implementation-language-and-stored-formats.md)
specifications, exact positive and rejection vectors, independent
second-language agreement and human review of final bytes. Ship readers
before writers. Keep old decoders and citations; never reinterpret v1,
promote drafts, import a preview cache or migrate on read.

### No filesystem shortcut

Even M1 needs an approved durable filesystem. The
[previous combined layout failed](../../scorecard/records/fsx-13/README.md).
For [#218](https://github.com/timfpark/collective/issues/218), require
human approval. Review the #494 directories and #495 file manifests together in
[#498](https://github.com/timfpark/collective/issues/498). Apply the
original capacity and serial cold-read limits before considering parallel
(#496) or batched (#497) reads. Require paired Full, locked and fresh
unseen runs on direct and simulated Tor, real small-machine and cold-disk
measurements and history independence. ADR 0044 moved the original
[five-newcomer trial (#209)](https://github.com/timfpark/collective/issues/209)
to M2.

**Outcome:** [ADR 0046](./0046-adaptive-public-filesystem.md) records
the adaptive layout decision under this gate, not a bounded fallback
or approval to write durable files.

If the adaptive tree fails or evidence is inconclusive, **stop**. Only
a separate human decision under #218 may consider a bounded blog layout.
Predeclare numerical limits for names, depth, entries, file sizes, parts,
objects and total bytes. Test each boundary and one past it. Reject
overflow explicitly before saving or offering anything; never truncate,
omit files or silently switch layouts. Compare whole reads, listings,
edits, recovery and resource costs against the existing control on the
supported range. Report unsupported cases, not a capacity win.

Both choices require **history independence**. Under one layout and
encoding policy, import the same final public paths, kinds, bytes and
included metadata from scratch and through different edits. Compare the
root CID and exact reachable CID-to-byte map, including interior nodes.
One difference vetoes adoption.
Preserve the original evaluation and all #218 evidence requirements.
Without affirmative human approval there, no adoption. Then require
fresh versions, specification and vectors (#350), implementation (#351)
and independent verification and freeze (#352).

### Keep the old links closed

The [ADR 0019 preview](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception)
stays disposable, public, in memory and on explicit numeric loopback
only (`draft=1`). [ADR 0027](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
allows a versioned durable snapshot link to name only a public directory,
with a loopback hint or no hint for local-only reading. Neither accepts
a living collection URL. Keep #357 and #361 as snapshot controls, not
publication.

Before any non-loopback link or serving path, require a human-reviewed
decision amending ADR 0027's link policy and ADR 0019's serving boundary
for a **separately selected, versioned prototype mode**. Amend
[ADR 0023](./0023-working-folders-and-local-editions.md) to distinguish
the new publication grant from a tree-only share. Never widen an
existing link or let one select the mode. Review any changes to
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)'s
ancestry checks and [ADR 0028](./0028-browsing-joined-collections.md)'s
snapshot bindings explicitly, not by relaxing verification.

Keep #528 through #539 unqueued **proposals**. Only after affirmative
human reviews of both
[#510](https://github.com/timfpark/collective/issues/510) and
[#511](https://github.com/timfpark/collective/issues/511), require human
triage of #528 through #536 for the prototype and #537 through #539 for
M6. Recheck scope, acceptance, dependencies and priority. Fixed selection
comes first. Refuse unavailable following rather than silently substituting
another choice.

### A URL is not permission

1. [#557](https://github.com/timfpark/collective/issues/557): Sam gives
   Maya U directly. It identifies the intended collection and carries a
   bounded public introduction, not a secret. A label or address proves
   neither authorship nor server identity. Check the whole input and both
   local policies before lookup, dialing or reuse. Permit only the approved
   route. Reject draft, mixed, private or Tor-only inputs with zero dials.
   No discovery, redirects, automatic relays or fallback.
2. [#556](https://github.com/timfpark/collective/issues/556): first prove
   the real installed host and client on loopback. Verify a current
   [scoped contact](./0021-scoped-peer-identities.md) and fresh proof
   from the intended server on this encrypted connection before content
   requests. Keep serving, publishing, storage and reading keys distinct.
   Apply [ADR 0022](./0022-peer-session-authentication.md) to each
   operation, stream and reuse, checking admission, live consent, role,
   exact resource and limits before lookup. Never downgrade failed proof.
   Test stale contacts, wrong peers, failed admission and revoked grants
   on reused connections. Require zero application data on rejection.
3. [#554](https://github.com/timfpark/collective/issues/554) and
   [#555](https://github.com/timfpark/collective/issues/555): qualify
   bounded, non-draft reads of exact objects and separately authorized
   policy and signed head evidence. Verify the policy chain, publisher,
   head and target independently of the server. Check each object's exact
   raw bytes against its CID before parsing or caching, then check schemas
   and required links along one path. No writes or general inventory.
   Deny even presence queries outside the grant.

## Who can authorize a run?

The [ADR 0020 control](./0020-joining-bootstrap-and-network-membership.md#real-machine-reachability)
[#234](https://github.com/timfpark/collective/issues/234) needs separate
human authorization. Use fixed public test bytes in a non-shipping
harness. Require positive results before
[#558](https://github.com/timfpark/collective/issues/558), then independent
security review of the exact direct-mode build for #569. Neither step
authorizes the demonstration.
[#568](https://github.com/timfpark/collective/issues/568) must prove clean
installation, package provenance and real key-provider setup on macOS
and Linux without compiling or starting a service.

For each off-machine run, obtain fresh human approval of the exact
reviewed builds, consenting operators, endpoints, interface, direction,
allowlisted route and port, traffic budgets, time window, abort and
cleanup plan. Keep identifying details private. No unattended trials,
off-machine CI tests, firewall changes or Internet rollout. Both people
must opt in to direct networking knowing that peers see addresses and
request patterns. The blog is public and copyable, not access-controlled
by keeping U secret. Keep
[private and Tor-only routing](./0012-threat-model-and-privacy-goals.md)
unchanged; neither has a direct fallback.

Require separate, default-no approval of publisher identity, audience,
exact serving scope and duration. Display names, bytes, release, network
exposure and foreground owner. Limit the grant (#535) to the reviewed
public proofs and tree until withdrawal, owner exit or the deadline,
whichever comes first. Reconfirm changes. On withdrawal, expiry,
lost authority or ownership, unexpected traffic or operator stop, cancel
pending work and streams, close connections and listeners and verify
teardown on both sides. Restart restores no serving consent. Account for
every destination, check no work remains and retire disposable test
state explicitly without deleting retained work.

Each evidence owner records sanitized build and fixture fingerprints,
platforms, actions, expected and observed bytes, traffic counts, timing,
failures, cleanup, reviewer and verdict on the linked issue. No secrets,
raw logs or personal data. Missing evidence, unapproved traffic, leaks,
wrong bytes or incomplete cleanup mean **hold**. Neither passing CI nor
closing issues constitutes a demonstration.

## Why stop at one blog?

A snapshot shortcut would miss publisher verification and independent
retention. A preconfigured reader would hide the hardest first contact.
Rebuilding a public tree costs time and space, but makes the disclosure
review testable. One direct route needs reachable machines and says
nothing about general availability. Multiple shares, large catalogs,
native mounts, optional transports, background hosting and Internet
discovery are not M5 requirements.

Keep [ADR 0011's human walkthroughs](./0011-user-walkthrough-and-day-1-day-2-workflows.md)
and [ADR 0008's scorecard](./0008-scorecard-for-evaluating-changes.md)
separate. Under [ADR 0031](./0031-select-sqlite-wal-for-local-storage.md),
[#442](https://github.com/timfpark/collective/issues/442) and
[#388](https://github.com/timfpark/collective/issues/388) still require
real platform, cold-disk, key-provider, controlled power-loss and
independent scanner evidence. No restart test proves power-loss safety.

The first general-purpose durable release needs the broader human gate
[#548](https://github.com/timfpark/collective/issues/548). In addition to
the private save, recovery, publication and M5 through M7 evidence, prove
that a helper can keep an unreadable backup, read only a granted album
and lose access to future edits after revocation
([#565](https://github.com/timfpark/collective/issues/565)). Check
encrypted public bundles separately under their Tor-only routing
([#566](https://github.com/timfpark/collective/issues/566)). Missing
transport, compatibility, security or interoperability evidence blocks
release even if Maya reads the blog.
