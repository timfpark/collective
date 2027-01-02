---
title: Saving, publishing and following a collection
description: How to save a blog, release just the reviewed files and stop reading or sharing one collection at a time.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - collections
  - sharing
  - publication
estimated_reading_time: 13
subsystems:
  - CLI
  - Filesystem
  - Versioning
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amends [ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0028](./0028-browsing-joined-collections.md);
amended 2026-12-30 by [ADR 0037](./0037-fixed-and-following-readers.md);
amended 2026-12-30 by [ADR 0038](./0038-link-targets.md);
amended 2026-12-31 by [ADR 0039](./0039-independent-snapshot-shares.md);
amended 2026-12-31 by [ADR 0041](./0041-protected-storage-setup.md)

**Teach version history first.** A collection is a body of work.
Edit ordinary files. `commit` saves an immutable edition on this computer,
even offline. An authorized publisher uses `publish` to announce which
reviewed edition is current. `share` lets others fetch specific content
from this computer. Each needs separate consent. Sharing a directory
once is a shortcut, not a way to save versions.

**Name the activity you want to end.** `leave blog` closes a reader.
`unshare photos` withdraws one offer. `stop` ends all sessions for this
account. Say what remains running. None deletes saved editions, recalls
copies or takes back a publication.

**Scope.** [#508](https://github.com/timfpark/collective/issues/508)
decides command-line interface (CLI) language and actions. **All
transcripts are proposed future behavior.** This design requires human
merge. It changes no executable, permission, format or network boundary.

*ADR 0037 saves the reader's choice for a living link. A follower uses
the next verified, readable publication without another prompt. A
separately confirmed rolling pin moves with that reader. `unfollow`
freezes both; `leave` forgets the reader, not the retained copy.*

*ADR 0038 distinguishes a share's existing link from a reader's
snapshot or collection link. Require a flag when the names coincide.*

*ADR 0039 lets the first standalone `share` terminal, like an explicit
host, own several confirmed snapshots. Later calls attach to that owner.
Withdrawing one offer does not end the terminal while others remain.*

*ADR 0041 covers Sam's first use before the walkthrough below.
`create` offers protected storage setup before asking about the folder.
`storage init` makes the same offer separately. Neither saves files.*

## What can someone else read?

The [feedback on #209](https://github.com/timfpark/collective/issues/209#issuecomment-8194805523)
was qualitative. The concepts made sense, but dense output hid the
important parts. It was hard to tell which stop command to use or whether
two collections could be shared at once. The reader preferred familiar
file tools to learning more prompt commands.

The [current preview](../../crates/collective-cli/docs/external/README.md)
has a flat `reader>` prompt, up to eight joined snapshots and **one**
confirmed `serve` per account. No edition history or publishing. Below,
start with the [personal blog](../../README.md#vision), not that shortcut.
The examples show both output streams together and abbreviate repeated
reviews and network notices, not steps the software may skip.

### Sam saves the whole folder

In his usual editor Sam saves `Index` in `blog/index.html` and `Hello`
in `blog/posts/hello-world.html` under `/work/web`. Each example text
file ends with a newline. Sam wants `other.txt` in his local history
but not on the blog, and `scratch.txt` in neither. He starts offline
with a protected account store and no sessions.

```text
$ cd /work/web
$ collective create --exclude scratch.txt
Start a local collection in /work/web excluding scratch.txt? [y/N] y
Files unchanged. No editions yet.
$ collective status
/work/web | No editions | Not published
New: blog/, blog/index.html, blog/posts/, blog/posts/hello-world.html,
     other.txt. Left out: scratch.txt.
Stopped. No listener. Sharing nothing. Donated: 0 B.
$ collective commit "First"
/work/web | First save | Add blog/, blog/index.html (6 B), blog/posts/,
blog/posts/hello-world.html (6 B), other.txt (8 B). Left out: scratch.txt.
Save here? [y/N] y
Edition 1 saved on this computer only. 0 other copies confirmed.
```

`create` registers the folder, not a publishing identity. `status` is
optional. Every plain `commit` reviews the whole registered folder
afresh, even from `blog/posts`. Show the actual root, last local edition,
additions, changes, unchanged entries, every removal and fixed exclusion.
Include hidden files and empty directories. Show sizes and short text
comparisons. Check the root, base edition, names and exact reviewed bytes
again at confirmation. Never fetch missing data for a save.

Report success only after the files, protection against eviction, history
and folder state can [recover together](./0025-local-storage-and-crash-consistency.md).
Later edits stay pending. Saving opens no listener, announces nothing,
donates no space and leaves any existing share alone.

### Sam releases just the blog

Follow [ADR 0033](./0033-public-releases-and-local-history.md). `E1`
means local edition 1. `P1` means Publication 1. `B` stands for the
verified identity of the public collection, not its name. Sam chooses
the saved directory, not today's working files. He approves the
publishing role separately from making anything public.

```text
$ collective publish --edition 1
Sam | /work/web | Edition 1 | Which saved directory? blog
New collection B | Publisher: Sam | Recovery: either of two keys, one offline
Bind this folder's blog/ to B as publisher? [y/N] y
Public: anyone can copy these files. First release of blog/:
  index.html (Index, 6 B), posts/, posts/hello-world.html (Hello, 6 B)
Public title (optional): <empty>
Readers see: Publication 1
Sign Publication 1 for B? [y/N] y
Signed here. Delivery not confirmed. Sharing nothing.
To offer this release: collective share --publication 1
```

`<empty>` means Return. A blank title uses the public number, never the
local note. Prepare a new plaintext tree for a private source; reuse
a tree only for identical approved public scope and encoding.
Review every included name, kind, size, byte content and public metadata
field. Show the destination and audience. A link, join or copy of the
folder gives no signing authority. Recheck the publisher's authority,
previous release and exact proposal before signing. If offline when a
refresh is required, reconnect and review again. On conflict or lost
authority, stop and check with the collection's stewards. Never replace
an inaccessible destination with a new collection.

Only say `Announcement sent. 0 other copies confirmed.` after Sam
separately approves the audience and sending the signed update succeeds.
A failed send leaves the signed release in place. Check authority and
retry delivery, not signing. Neither an announcement nor a successful
read is a backup. Count another complete copy only when a distinct peer
confirms it verified and flushed the **entire** edition to durable storage,
not just the announcement or changed files.

### One link, two choices

For this [future two-reader exercise](./0032-collective-0-1-acceptance.md#m6-a-living-collection)
use separate accounts on one computer. Each person explicitly starts
`collective host` in another terminal. It starts empty, with no peer
listener. This needs separate approval for authenticated, encrypted
connections on this computer (loopback). Sam still has to agree to host.

```text
$ collective share --publication 1 --as blog
B | Publication 1 | index.html (6 B), posts/, posts/hello-world.html (6 B)
Also offer the public commit and proofs of this release only.
Direct, this machine only. Anyone here can copy it. Not anonymous.
Foreground host. Closing this tab will NOT end sharing.
Share until unshare blog or host exit? [y/N] y
Sharing blog. To withdraw: collective unshare blog
<U>
$ collective link blog
<U>
```

Sam sends **the same** public collection link `U` to Maya and Jo.
It identifies B across releases. `R1` abbreviates the full content
identifier (CID) of the exact public directory. `F` cites those files
without a peer address. It never follows B or guarantees availability.

```text
Maya  collective join --follow '<U>'               -> blog, following B at P1
Jo    collective join --fixed '<U>'                -> blog, fixed at P1
Jo    collective link --snapshot blog              -> <F>
Jo    collective pin add blog                      -> review space, confirm P1
Maya  collective ls blog                           -> index.html, posts/
Maya  collective open blog/posts/hello-world.html  -> Hello
      VERIFIED blog/posts/hello-world.html at R1 (6 B)
```

Both verify publisher authority, the target and its readable root
before binding a name. Jo resolves U once, with no update checks.
Jo's separate **pin** protects P1 locally after verification and a
durable save. Joining alone promises neither offline access nor future
updates. Maya explicitly asks to follow B. A snapshot citation
cannot be followed. Neither reader serves or donates.

### Four saves, two public releases

Sam stops offering P1 without undoing its publication. These notes and
edition numbers are visible **only to Sam**. Each commit below includes
a fresh review and confirmation.

```text
Sam   collective unshare blog                     -> host still running
      Add blog/next.html (Next) and blog/draft.html (Draft).
Sam   collective commit "Private note two"         -> E2 saved here only
      Remove blog/draft.html.
Sam   collective commit "Private note three"       -> E3 saved here only
      Change the post to Hello again.
Sam   collective commit "Correction"               -> E4 saved here only
      Edit the working post to Pending.
Sam   collective history                          -> 4 Correction,
      3 Private note three, 2 Private note two, 1 First
Sam   collective open --edition 1 blog/posts/hello-world.html -> Hello
```

The old read leaves `Pending` untouched. Sam now selects E4, not the
working folder, for the same public destination.

```text
Sam   collective publish --edition 4
      B | Public, copyable by anyone | blog/ since Publication 1
      New: next.html (Next, 5 B). Make this file public? [y/N] y
      Change posts/hello-world.html (Hello -> Hello again, 6 B -> 12 B).
      Keep index.html (6 B) and posts/. No removals.
      Public title (optional): <empty>
      Sign Publication 2 for B? [y/N] y
      Signed here. Delivery not confirmed. Sharing nothing.
Sam   collective share --publication 2 --as blog  -> review again, confirm P2
Maya  collective open blog/posts/hello-world.html  -> Hello again
Jo    collective open blog/posts/hello-world.html  -> Hello
Maya  collective unfollow blog                    -> fixed at P2
```

Compare the **entire selection from E4 against the last signed release
P1**, not against E3 or the last command's selection. `next.html` is new
to readers even if Sam saved only the correction last time. Declining
it cancels publication; prepare another edition. Show removals too.
No change to files or public metadata means no new release.

Only Sam sees the mapping **E1 to P1, E4 to P2**. P1 has no parent.
P2 names **only P1** as parent. Public history, links, proofs, replies
and receipts reveal no local notes, identifiers, parent pointers, save
numbers or count. No `draft.html`, `other.txt`, `scratch.txt` or `Pending`.
This does not hide anything still present in the approved files.

Maya's read above is **after** P2 verifies. If only the announcement
arrives, say `Update known; still reading Publication 1`. Keep the prior
readable version on unavailable data, stale evidence or conflict; explain
why and never switch mid-read. `unfollow` stops updates, not reading.
Jo can reopen `collective open '<F>' posts/hello-world.html` offline.

## Which blog did I open?

Keep [ADR 0028's navigation](./0028-browsing-joined-collections.md#standalone).
In a separate example two friends send links `<A>` and `<C>` to different
fixed snapshots, both suggesting `blog`. An **alias** is the reader's
local name for a verified root, not proof of a friend's identity. With
the page path known, no name question or `cd` precedes the first read.

```text
$ collective join '<A>'
DRAFT PUBLIC | Direct (loopback only; not anonymous)
Joined blog at A (root verified). Standalone reader. Donated: 0 B.
No listener. Sharing nothing. To leave: leave blog
[/] reader> open blog/posts/hello-world.html
Hello
VERIFIED blog/posts/hello-world.html at A (6 B)
[/] reader> ls blog
blog-2/
posts/
[/] reader> cd blog
[/blog] reader> join <C>
Joined blog-2 at C (root verified). Reader only.
[/blog] reader> open blog-2/title.txt
Child
VERIFIED blog/blog-2/title.txt at A (6 B)
[/blog] reader> cd /
[/] reader> open blog-2/title.txt
Friend
VERIFIED blog-2/title.txt at C (7 B)
```

- **Shell:** `collective ls` lists joined names locally, one per line
  in byte order. With none, succeed with empty output and a hint to join.
  `collective ls blog` lists the directory. Start every joined path with
  the alias, regardless of prompt location or working folder. Separate
  names with `/`, never a colon. `collective open '<link>' <path>` reads
  once relative to the link, without joining.
- **Prompt:** start at `[/] reader>` even with one join. Show the
  location. At `/`, `ls` lists aliases and `blog-2` selects C. Inside
  `blog`, `ls` lists that directory and `blog-2` means only its child.
  Never retry a failed lookup in another root or on disk. Move only on
  verified `cd <directory>` or local `cd /`, never on another join.
  Keep contextual `help`, not a second shell.
- **Working folder:** `collective open --edition 1 blog/index.html`
  starts at Sam's saved `web/`. Here `blog` is an actual directory.
  Only shell `status` adds working-folder review to account sessions.
  Outside, say `No working folder here` and suggest changing directory
  or `collective create`.

To choose a name up front, use `collective join --as sam-blog '<A>'`.
To rename the second join, run `collective rename blog-2 lee-blog` in a
shell. Keep [safe local names](./0028-browsing-joined-collections.md#which-bytes-does-a-name-select).
On collision, suffix a suggestion with the first free number from 2.
Reject unsafe, overlong or occupied explicit names, including case
collisions. List names and choose another. Repeating a snapshot root
keeps its alias and source without dialing, even with a new hint.

Rename at the owner in one step. Update the displayed name without
moving. The old spelling stops working. No new connection, cache copy,
permission or change to the publisher, folder or share. Capture one root
per read; reuse of a name cannot redirect it or admit a late reply.

## Stop just one thing

**Keep one share per account** until the
[catalog and named controls](./0039-independent-snapshot-shares.md#compatibility-and-verification)
ship together.
Refuse a second without replacing the first. Two accounts can each
stop their own share.

Only **after** independent sharing is supported, try this extension.
Sam's foreground host still offers P2. He also reads a friend's snapshot
called `blog`. From `/demo` he offers a public photo. A reader and a
share can have the same name because the command selects the role.

```text
$ collective share --as photos ./photos
Snapshot /demo/photos: beach.jpg (840 B). Direct, this machine only.
Anyone here can copy it. Closing this tab will NOT end sharing.
Share until unshare photos or host exit? [y/N] y
<photos-link>
$ collective shares
blog    Publication 2  public on this machine  host until withdrawn or exit
photos  /demo/photos   public on this machine  host until withdrawn or exit
$ collective link photos
<photos-link>
$ collective leave blog
Left reader blog. Still sharing blog and photos.
$ collective unshare photos
Stopped sharing photos. Copies may remain. Still sharing blog.
$ collective stop
Stopped this account's host. No readers or shares running.
```

Require exactly one source; never guess the latest. Verify it locally
before asking. Show the name, every entry, size, audience, network
exposure, owner and lifetime including any deadline. Default to no.
No new listener, access or usable link before confirmation. Declining
or failing leaves existing offers alone.

| Source | What the confirmation covers |
| --- | --- |
| `share <directory>` | Freeze the caller's actual directory, including hidden files. Working-folder exclusions do **not** apply. No history or live updates. |
| `share --edition <n>` | Only that saved public file tree. No commit, notes, earlier-only files or working edits. Refuse private or incomplete editions; never convert or fetch silently. |
| `share --publication <n>` | Separate grant for exactly that public release, its tree and public verification proofs. No parent contents, archive or next release. |

Keep `serve <directory>` and `serve --edition <n>` as synonyms for the
two snapshot forms. Keep `unserve` for `unshare`. Same review, permissions,
output and exit codes, not a second way to grant access.
Suggest a safe share name; `--as` sets it explicitly. Refuse a name
already used by another share.
`shares` lists active offers in name order. `link --share <name>` prints
just that offer's existing link. Shorten it to `link <name>` only if no
reader has that name. For a reader, `link --snapshot <alias>` cites the
selected content and `link --collection <alias>` repeats the living link
if joined by one. No sharing or polling. See
[link choices and errors](./0038-link-targets.md#which-name-does-the-command-use).

- `leave <alias>` ends just that reader. Bare `leave` works only inside
  a collection at the prompt. At `/` require the name. Leaving the
  current reader, even from outside, resets to `/`, never to another
  reader. Leaving any other preserves location. The last leave ends
  standalone `join`, not a host or share.
- `unshare <name>` stops new deliveries and cancels and drains only
  that offer before confirming. Bare `unshare` or `unserve` withdraws
  the sole share; with none report nothing to withdraw. With several,
  require a name. Unknown, stale or ambiguous targets change nothing:
  run `collective shares` and name one.
- Without a host, `join` and `share` run in separate foreground terminals.
  Ctrl-D at the prompt closes its readers. Ctrl-C or closing an owner
  ends what **it** owns. Closing a client tab leaves confirmed work with
  the host. `stop` ends the host or all standalone sessions for this
  account. Wait for shutdown; never infer it from lost contact. Restart
  restores no serving permission. Saved editions and pins survive.

## Save only some changes, later

Keep the whole-folder default. Offer two mutually exclusive ways to
choose **changes for this save only**, not files allowed to go public:

```text
$ collective commit "Correct the post" --only blog/posts/hello-world.html
/work/web | From edition 3 | Change blog/posts/hello-world.html
Keep other.txt as saved. Its edit stays pending. Left out: scratch.txt.
Save here? [y/N]
```

In this variation Sam has also edited `other.txt`. Repeat `--only <path>`
for more changes. Paths start at the displayed registered root even when
invoked below it. Use [exact confined paths](./0018-read-only-filesystem.md#names-and-confinement),
not patterns or aliases. Reject absolute, escaping, unknown, unchanged,
duplicate, overlapping or excluded selectors.

Alternatively, `collective commit "Correct the post" --choose` offers
the same files, directories and removals as numbered text choices,
initially none. Offer cancellation and a separate final review. Never
interpret a filename as input. No persistent staging, selection or hunks
(edits to part of a file).

1. Start with the verified **last local edition**, empty only before
   the first save. Apply selected whole-file additions and changes with
   required parent directories. Selecting a directory takes all changes
   in its included subtree, including empty directories and removals.
   Fixed exclusions stay outside, never deletions.
2. Prove absence by a complete scan, never an access failure. Show a
   rename as removal plus addition. Select both to move: selecting just
   the new name keeps both in the edition; selecting only the old removes
   it and leaves the addition pending. Never guess from matching bytes.
3. Carry forward unselected base entries even if edited or deleted on
   disk. Omit unselected additions. Show the complete result, exclusions
   and remaining work. Revalidate the folder, base and bytes at the
   same default-no confirmation. Reject conflicting paths or incomplete
   scans. Never fall back to saving everything. Leave working files
   untouched. The next plain commit reviews all remaining changes.

`--only` is **not** a privacy filter. In the example, `next.html` is
already in edition 3 and will still be in the publication review.

## Short output, safe decisions

Lead with the result, what remains and the next useful action. Keep
help examples specific to the current shell or prompt. `status` shows
the owner, readers and versions, evictable cache versus retained copies,
donation, listener, announcements and each share's scope, audience and
end condition. Distinguish pending from active. Help, status and local
name lists never contact peers.

Use `--verbose` for bounded diagnostics, not decisions. For example,
`collective status --verbose` adds slot use and cache accounting;
`collective open --verbose blog/index.html` adds verification steps.
Both keep the same result. Never hide a disclosure, consent question,
network limit, verification result, failure or uncertainty there.

Keep the network notice on every network action, including `DRAFT PUBLIC`
and `Direct (loopback only; not anonymous)` in the preview. Show the
full root on join and verification. Check exact bytes before parsing,
then check the path and required links. `VERIFIED` describes that read,
not freshness, publisher trust for a snapshot or another copy.

Keep [the output and exit contract](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures).
Standard output (stdout) carries only the requested result: exact verified
bytes for `open` (no added newline), one link for `share` or `link`, or
the requested listing or report. Send prompts, notices, verification,
extra diagnostics and errors to standard error (stderr). Host activity
shows counts, not filenames, links or identities. No secrets in arguments,
output or logs. Never echo rejected input, even with `--verbose`.

| If this happens | Default response and next action |
| --- | --- |
| Unknown reader or bad path | List names with `collective ls`, check spelling and use the displayed path. At the prompt show the error code and stay open. |
| Invalid or unsupported link | No connection attempted. Copy the whole quoted link or use a compatible client. Never suggest dropping a privacy requirement. |
| Name absent vs. unavailable | Only a verified directory proves absence (`3`): list it. Missing data (`4`): say whether unavailable locally or from peers and why; reconnect to that source or ask for the same snapshot. |
| Unsupported format, mismatched bytes or inconsistent links | Update the reader (`5`), discard bad bytes and check the source (`6`), or request a corrected edition (`7`). No file or listing on failed verification. |
| Decline, end of input, cancellation before saving, empty selection or no changes | No success, remembered choices or new edition. Keep edits; inspect `status` and choose again. A changed root, competing save or changed bytes invalidate consent. Review afresh. |
| Missing data, denied access or full disk | Name the problem. Restore access or space, check `history` and review again. Never omit a path to proceed. |
| Lost control | `UNKNOWN: check the owning terminal` (exit `1`), not `Stopped` or `Sharing nothing`. Check `status` before retrying. No takeover or replay. |
| Uncertain save or signature | Report unknown outcome, never success. Block writes. Recover and check the recorded result and `history` before retrying. Never sign again to find out. |

For scripts use one-shot `open` or an explicit host, exact names and
`--fixed` or `--follow` for a living link. Reject conflicting or unsupported
choices; never substitute one. Without interactive input and a visible
prompt, refuse `--choose`; suggest `--only` or a terminal. No option
implies approval. If a review cannot be shown and explicitly confirmed,
fail nonzero and ask to rerun interactively. Check exit status before
using redirected output; a write failure can leave a partial copy.

## Alternatives and costs

Publishing the last change is shorter but would hide `next.html`.
Separate reviews cost attention and a second public tree for private
sources. A staging area would remember selections but also stale intent.
Guessing from the current directory, the number of readers or the last
share saves typing at the risk of reading or stopping the wrong thing.
Use visible locations and names instead. Keep ordinary filesystem tools
as a [separate mount decision, #512](https://github.com/timfpark/collective/issues/512).

## Compatibility and implementation handoff

Keep the preview disposable, public, in memory and on explicit numeric
loopback only. Reject private, Tor-only, mixed and living inputs before
dialing or reusing a connection. No fallback, automatic service or
promotion of draft links or caches. Keep [ADR 0027's fixed links](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
and [ADR 0032's gates](./0032-collective-0-1-acceptance.md#keep-the-old-links-closed).
No new route or authorization to run a trial.

Use the existing work, not new prerequisites for this decision:

| Area | Handoff |
| --- | --- |
| Readers | #574 implemented #429, not [#430](https://github.com/timfpark/collective/issues/430) (shell listings, session status and navigation). Keep #429 through #431 as the eight-join control. [#499](https://github.com/timfpark/collective/issues/499) separates membership, active work, evictable bytes and retention. No new scale, persistence or resource policy here. |
| Presentation | [#513](https://github.com/timfpark/collective/issues/513) covers concise and verbose output; [#514](https://github.com/timfpark/collective/issues/514) covers `join --as` and local rename. Check both owners, collisions, failed joins and late replies after reuse. |
| Sharing | [#515](https://github.com/timfpark/collective/issues/515) keeps compatible single-share commands. #509 owns independent consent and limits; [#517](https://github.com/timfpark/collective/issues/517) adds listing, link lookup and withdrawal by name. [#357](https://github.com/timfpark/collective/issues/357) and [#361](https://github.com/timfpark/collective/issues/361) remain fixed durable reads and confirmed tree-only offers. |
| Saving | [#353](https://github.com/timfpark/collective/issues/353) owns shell folder review, [#354](https://github.com/timfpark/collective/issues/354) the fresh whole-folder save. [#521](https://github.com/timfpark/collective/issues/521) constructs complete editions, [#522](https://github.com/timfpark/collective/issues/522) adds `--only`, [#523](https://github.com/timfpark/collective/issues/523) adds `--choose`. Compare both selections, remaining work and restart outcomes. Require the same public root and reachable bytes as a clean import under the same encoding. |
| Living collections | #510 ([ADR 0033](./0033-public-releases-and-local-history.md)) governs public history. [#511](https://github.com/timfpark/collective/issues/511) owns reader policy and catch-up. [#532](https://github.com/timfpark/collective/issues/532) reviews disclosure, #534 distinguishes links, #535 delivers and [#536](https://github.com/timfpark/collective/issues/536) binds a verified reader, fixed first. Do not offer following before #537. |

The publication and following work (#528 through #539) remains proposed,
not queued. Require human review of #510 and #511 and subsequent human
triage. Never infer a living identity from a directory CID.

## How to check understanding

**Uncoached human tasks, not results.** Give volunteers synthetic files,
links and the published guide, not commands. Record predictions before
actions, wrong turns, requests for help, recovery and failures.

| Trial | Task and traps |
| --- | --- |
| [#209](https://github.com/timfpark/collective/issues/209) | Open a verified page and leave. Explain network reach, temporary cache versus hosting or donation, a missing name versus an unavailable file and how to exit. |
| [#432](https://github.com/timfpark/collective/issues/432) | Vary the order of alias-only and navigable prompts. Identify overlapping pages in `town`, `music` and `town/music`. Leave only `town`; verify `music` and the `notices` share survive. Predict each terminal closure. |
| [#362](https://github.com/timfpark/collective/issues/362) | Save two editions offline without a stray note. Restart, read both without overwriting a pending edit, then share and withdraw only the correction. What survived? What would prove another copy? |
| [#520](https://github.com/timfpark/collective/issues/520) | Distinguish two blogs suggesting the same name. Rename one, decline once, confirm two shares and retrieve one link. Predict then check each reader and offer after leaving one reader, withdrawing photos and stopping the host. Can earlier copies still be read? |

**Advisory measurements, not volunteers.** Keep failures and unsupported
cases visible. Do not count scripted speed as comprehension or activate
[Stage 4](./0008-scorecard-for-evaluating-changes.md#8-ease-of-use).

| Work | Check |
| --- | --- |
| [#474](https://github.com/timfpark/collective/issues/474) | Version tasks. Count setup, each link transfer, command and prompt response. Reject hidden steps. Preserve the four-action preview control: install, transfer one link, join, open. |
| [#483](https://github.com/timfpark/collective/issues/483) | Run the real preview. Separate exact stdout from verification on stderr. Exercise failed lookups, disconnected reads, declined consent, withdrawal and crash recovery without automatic hosting or renewed consent. |
| [#488](https://github.com/timfpark/collective/issues/488) | Compare two roots and exact bytes. No cross-root fallback or peer requests for local operations. Leave one, fail a join and disconnect a source without disturbing the other reader or share. |
| [#489](https://github.com/timfpark/collective/issues/489) | Measure offline saves, historical reads and selected-edition sharing separately. Test cancellation and storage failure. Require zero peer traffic during local work, intact pending edits and no leaked notes, earlier-only files or drafts. Keep publication and following evidence separate. |
