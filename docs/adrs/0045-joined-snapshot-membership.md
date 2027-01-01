---
title: Joining snapshots without keeping readers running
description: How to keep thousands of temporary names, read two archives at a time and measure the cost before changing the preview.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - snapshots
  - aliases
  - cache
estimated_reading_time: 12
subsystems:
  - CLI
  - Filesystem
  - Storage
  - Docs
---

## Decision summary

Status: Accepted; amends [ADR 0028](./0028-browsing-joined-collections.md)

**Remember the snapshot, not a running reader.** Test an in-memory
catalog of local names with a byte budget for metadata. Borrow a reader
only while doing work. Evict cached pages to make room, never a name or
the reader's place in an archive. Joining neither keeps a copy offline
nor grants permission to serve or publish.

**Keep eight joins as the control.** The engineering target is **10,000
verified temporary snapshot bindings**, not a new limit or 10,000 open
files, connections or hosts. Only a positive, human-reviewed decision
on [the evidence below](#how-to-decide) can change the default.

**Scope.** [#499](https://github.com/timfpark/collective/issues/499)
(Scalable Collection Membership, SCM-1) is design only. Human review
required. No change to the [preview](../../crates/collective-cli/docs/external/README.md),
commands, formats, permissions or limits. Keep draft snapshots public,
in memory and on same-machine loopback only. No persistent joins,
private access, subscriptions or mounts (including FUSE). This work
neither requires nor gates local authoring.

## What does a join keep?

A librarian comparing two pages may have eight archives open. Today
joining a ninth means giving up a name, even if six readers are idle.
Each [reader slot](../../crates/collective-cli/src/session/readers.rs)
holds a host, route and cancellation state. Eight permanent slots make
cleanup simple and bound metadata. Raising the count also grows the
[per-object reader table](../../crates/collective-cli/src/session/cache.rs)
and [status reply](../../crates/collective-cli/src/session/status.rs).
Recycling the least recently used *name* instead would break scripts
and could redirect a later command. A disk catalog would change what
survives a restart. Test these four lifetimes instead:

| What | What it costs and when it ends |
| --- | --- |
| Membership | Bind an **alias** (local name) to a verified immutable directory's **content identifier (CID)**, one permitted source hint, policy and a fresh identity for this join (its **generation**). Keep it until explicit leave or owner exit. No dedicated host, runtime, task, timer, socket, peer polling or private cache while idle. |
| Active operation | Borrow verification or read capacity, routing, cancellation, connections and temporary buffers on demand. Return them after delivery or after failure or cancellation drains. |
| Verified cache | Share exact raw bytes by expected CID in evictable memory. Even a root can be evicted. A **claim** records which join has used a resident object, not a right to keep it. |
| Retained content | A **pin** would require separate consent, space and a complete verified, flushed copy. Leaving would not release it. The draft preview has no pins or offline guarantee. |

The catalog costs extra indexes, admission checks and possibly another
fetch on return. A snapshot never advances. [Following a living collection](./0037-fixed-and-following-readers.md)
remembers a collection identity and update choice, not just a directory
CID. Never infer that choice from identical files.

## Finding one archive in 10,000

**Proposed interactions, not commands available today.** As in
[the two-page example](./0028-browsing-joined-collections.md#comparing-two-pages),
`T`, `M` and `S` abbreviate full root CIDs. The examples combine both
output streams and omit repeated network notices.

### Shell with an explicit foreground host

The host owns 10,000 joins and one separately confirmed share. The town
root was evicted and its source has stopped. Only `open` needs to find
out whether that source can answer.

```text
$ collective status
Owner: foreground host | 10,000 joined, 0 joining, 0 leaving | 0 reads
List: collective ls | Inspect: collective status --reader <alias>

Sharing notices at S until unshare or host exit.
Listener: 127.0.0.1:49154 | Anyone on this machine can copy it.

DRAFT PUBLIC | Direct (loopback only; not anonymous)
Evictable cache | Offline copies: none | Donated: 0 B | Announcing: no
$ collective ls | wc -l
10000
$ collective ls --prefix town
town
town-2
$ collective status --reader town --verbose
town at T | verified at join | root not cached | idle | not kept offline
town: 0 B cached | Shared: 9 MiB / 16 MiB (counts can overlap)
$ collective open town/page-07.txt
Root T unavailable locally; source unreachable. Still joined. Try later.
$ collective leave town
Left town. 9,999 joined. Host still sharing notices at S.
```

Use maintained counts, not a walk of the catalog. Show the account
owner, work in progress, pending versus confirmed sharing, listener,
audience and lifetime even without `--verbose`. Inspect one exact alias
for its root and state. Verification at join proves neither current
availability nor publisher identity. An unknown alias reports
`Not joined` (`1`). Never print reader addresses. Show reader names and
roots only to the caller; keep host activity notices to counts.
Verbose diagnostics add bounded budget and usage counters on standard
error, not more names. Keep [#353](https://github.com/timfpark/collective/issues/353)'s
whole working-folder review a separate section of plain shell `status`,
not shown here. Neither reader inspection nor the prompt scans a folder.

### Standalone prompt

Here the first `join` terminal already owns 9,999 joins, including
`town`. Its `music` subdirectory is not the new `music` alias.

```text
[/] reader> cd town
[/town] reader> join <music-link>
Joined music at M (root verified). 10,000 joined. Sharing nothing.
[/town] reader> open music/page-07.txt
Band
VERIFIED town/music/page-07.txt at T (5 B)
[/town] reader> cd missing
No such name in town at T (3). Try ls.
[/town] reader> cd /
[/] reader> ls --prefix mus
music
[/] reader> status --reader music
music at M | verified at join | root cached | idle | not kept offline
[/] reader> open music/page-07.txt
Waltz
VERIFIED music/page-07.txt at M (6 B)
[/] reader> leave music
Left music. 9,999 joined. Sharing nothing.
```

Keep [the navigation rules](./0035-collection-cli.md#which-blog-did-i-open)
at every size, even one. Shell paths start with an alias. Start the
prompt at `/`. Inside an archive every component is relative to the
displayed directory. Check the whole path including that location
against [the draft limits](./0018-read-only-filesystem.md#limits-for-the-first-draft).
Only a verified `cd` moves inside; `cd /` resets locally. Keep the
location as generation and relative path, not a cached directory.
Renaming changes the displayed alias without moving. Never retry a
child as an alias or a path on disk. `open <link> <path>` stays a
separate one-shot read.

### A bounded list, not a large directory

Bare shell `collective ls` and `ls` at `/` list joined aliases, not
pending or closing ones, one per line in unsigned byte order. Only
there allow `--prefix` with a literal, case-sensitive alias prefix of
1 to 32 bytes. It filters names, never resolves a path. No matches
means success with empty standard output; hint on standard error if
nothing is joined. Help, status, alias listings and `cd /` make **zero
peer requests**.

- Keep [account-private control](../../crates/collective-cli/docs/internal/README.md#account-only-control)
  at 16 simultaneous exchanges, two seconds per ordinary exchange and
  **16 KiB per ordinary body**. Use checked wide counts, not the old
  one-byte reader count. Summary and detail each fit one reply. Reject
  incompatible versions rather than guessing or truncating.
- For aliases, pull pages on one versioned private stream. Each body
  including framing metadata fits 16 KiB: at most 128 complete names
  (4,224 bytes including newlines). Seek in the ordered index by prefix
  and then strictly after the last name. Keep only that position, filter
  and catalog revision per stream. Buffer one checked page at each end,
  never all names. Apply the same bounds at the prompt.
- Change the revision on every visible addition, removal or rename, not
  on cache activity. Check it on each page and at the end marker. Never
  hold a catalog lock while waiting for output. Allow two seconds per
  page and 30 seconds overall. On change, interruption, broken output
  or missing end marker, cancel, release the cursor and fail nonzero.
  A prefix may have printed. Say the list is incomplete; discard it
  and run `ls` again. Check `ls`'s own exit status even in a pipeline.
  Never splice revisions or resume on a new owner.
- `ls town` still verifies an actual directory, **not** an alias page.
  Keep its [separate listing reply](../../crates/collective-cli/src/control.rs):
  up to 256 entries of 255 bytes plus optional `/` and newline each
  (65,792 bytes). Check the entire directory before output. Fetch no
  listed children. Neither this limit nor a peer operation applies to
  the number of local aliases.

## Admission and accounting

Match [the eight-join control](./0028-browsing-joined-collections.md#reading-status-and-bounding-memory)
per account: **one verifying join, two simultaneous joined reads,
16 MiB total raw cache and one separately confirmed share**. In the
control, reservations and closing readers still count toward eight.
Do not scale [sharing](./0039-independent-snapshot-shares.md#compatibility-and-verification)
at the same time. Its separate 16 MiB store serves only the approved
tree, never reader data. One-shot reads have their own temporary costs.
The cache is **not** a process memory limit.

Use these additional byte budgets for the **experiment**, not as
shipping defaults. Charge allocated capacity, including unused space
and growth during resizing, plus outstanding reservations. Check sums
and limits before allocation. Count draining work until released.

| Resource | Trial ceiling and charges |
| --- | --- |
| Catalog | 16 MiB for bindings, hints, generations, alias, collision and root indexes, counters and reservations. Reserve space for one maximum-length prompt location. Exact alias and root lookups must not scan all joins. |
| Cache bookkeeping | 16 MiB separate from raw bytes for object and eviction indexes, in-use guards, sparse `(generation, CID)` claims and reverse lookups. No array per object sized by the population. |
| Work buffers | 32 MiB for join preparation; 576 MiB per joined read including up to 256 MiB of file output at each end and 64 MiB scratch. Include staged bytes, decoding and transfer copies. Keep the tighter [object bounds](../../spec/formats/draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary) of 4 MiB raw and 16 MiB decoded. |
| Local control | 256 KiB per exchange for control buffers, directory output and cursors. Reserve control capacity for status, cancellation, withdrawal and stop even with stalled readers and listings. |

### Verify once before binding

1. Both caller and owner check the entire link and policy **before
   lookup, dialing or connection reuse**. Keep [ADR 0019's exception](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception):
   one explicit `127.0.0.1` or `[::1]` and port. Reject private, living,
   mixed, malformed or Tor-only inputs without dialing or echoing them.
   No discovery, name resolution, redirects or fallback.
2. A repeat of a joined root returns `Already joined` with its existing
   name and CID, even at budget. No dial, new claim or hint change.
   A closing root is busy. Distinct versions get distinct bindings.
   Serialize [name allocation](./0028-browsing-joined-collections.md#which-bytes-does-a-name-select):
   reserve case-insensitively, look up exact spelling, suffix suggestions
   only, within 32 bytes. Never renumber survivors.
3. Reserve known metadata growth, work and the verifier before dialing.
   Refuse excess demand without queuing: `Busy (1). Try again.` or
   `Catalog budget reached (1). Nothing joined. Check status --verbose.`
   Never evict a binding or location. Check costs known only later
   before each expansion and again at commit.
4. Stage just the root, locally first, then from the supplied source.
   Verify raw bytes against the CID before parsing. Require a supported
   public directory, valid names, schema and matching child links.
   Fetch no children. Have an attached client check the proposed root
   and alias, including suffixes beyond the eight-slot range, before
   commit. Plan eligible evictions first. Commit the name, generation,
   policy, hint, indexes and cached root claim together or fail busy
   if the root cannot fit. Failure or cancellation before commit releases
   all reservations without changing cache order, evicting anything or
   moving the prompt.

### Return to the same page

Capture generation, root, source, policy and relative path once before
dispatch. For `open`, directory `ls` or verifying `cd`, reserve known
buffer costs and a read permit through delivery or return `Busy` before
dialing. Check the policy again before contact. Keep one peer request
at a time per operation and the [existing deadlines](../../crates/collective-cli/docs/internal/README.md#joining-and-dispatch).

On a read, fetch only missing objects, including an evicted root if
needed, from **this binding's source only**. Never borrow another
reader's route. Verify each object's exact bytes against the expected
CID on this path before parsing, even on a cache hit. Check the schema,
kind and child links independently on each path.

Charge each resident CID once globally and once per claiming join in
its overlapping usage count. Evict least recently used objects across
all joins, skipping in-use objects. Remove their claims and update all
counts together. If a new object cannot fit, finish the verified read
without caching it. If a shared hit needs a claim that cannot fit,
report `Busy` rather than losing track of a user of those bytes.

An unreachable root means **unavailable (`4`)**, not forgotten. Keep
the binding and location. Retry later, or explicitly leave and rejoin
the same root to change sources. Only a checked parent proves absence
(`3`). Preserve [the other failures and stream rules](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures).
No file or directory output on failed verification. Only exact verified
file bytes go to standard output for `open`; send receipts with the full
root, notices, prompts and errors to standard error.

### Leave one, or stop the owner

Use [one explicit foreground host or standalone reader](./0028-browsing-joined-collections.md#leaving-interruption-and-restart),
never a background service. Start standalone only on confirmed host
absence. Add joins at its prompt, not through a second shell. Another
shell can inspect, read or leave. Interrupting a client cancels only
its operation (`130`), not committed joins or a host-owned share.

`leave` takes an alias unless leaving the current archive at the prompt.
Block new work for that generation. Cancel and drain its operations,
including blocked delivery, then release its claims and unclaimed
objects **before acknowledgement or alias reuse**. Recheck
generation and cancellation after waits, before output, cache changes
or prompt movement. Drop late results. A reused spelling gets a new
generation; an already delivered result still cites its original root.
Leaving the current join, even externally, discards pending input and
redraws `/`, never a survivor. Leaving another preserves location.
The last leave or end of input closes standalone `join` and cancels
pending additions, not a host or separate share.

Owner exit ends only what it owns. `stop` cancels all sessions for this
account. Wait for work, connections and control endpoints to close.
Lost control means `UNKNOWN` (`1`), never success, takeover or replay.
Restart empty: no draft names, hints, cache, location, peer listeners
or consent. Reading donates 0 B, announces nothing and opens no peer
listener. Only a separate `share` (`serve`) confirmation permits one.

## How to decide

These are **predeclared trial budgets, not results or scorecard floors**.
Freeze the revision, commands, build, machine, generator version, input
and operation hashes, ordered seeds, expected answers, budgets, faults
and cache checkpoints before scoring. Use synthetic data in memory and
a bounded number of test sources, not a process per archive.

### Matched runs

- Use the [filesystem benchmark's reference machine](../../crates/collective-sim-cli/docs/external/filesystem-benchmark.md):
  Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4, on power, otherwise
  idle. Use the [pinned toolchain](../../rust-toolchain.toml), locked
  release builds, fresh owners, isolated accounts and loopback only.
  Alternate run order. Other machines are separate observations.
- Vary distinct roots through 0, 1, 2, 8, 9, 100, 1,000 and 10,000,
  holding active demand fixed. Verify the control refuses the ninth
  and the catalog admits it with space. Above eight the control is
  **unsupported**, not zero cost. Separate empty startup, generated
  metadata, modeled populations and actual verified joins. Only the
  last count toward the target.
- Attempt **100,000 and 1,000,000 as stress probes only**. Try the normal
  budget first. If full, record the refusal and repeat with up to 1 GiB
  of catalog metadata. Stop at 4 GiB total resident memory or 30 minutes
  per probe. Report requested and reached counts and the stopping reason.
  A safe stop is not a success at that size or a new membership limit.
- At fixed population vary a two-archive hot set, uniform and skewed
  access, idle periods, one and two reads, and excess bursts. Include
  duplicate roots, colliding names, two versions, shared and disjoint
  data, a failed join at capacity and the `town/music/notices` case.
  Force root eviction, source loss, corruption, stalled reads, leave
  and late replies after reuse. Interrupt enumeration across frames
  with a slow client, a disconnect and a catalog change. Check exact
  names, roots, bytes, errors, expected peer use and continued access to
  the other reader and share.
- Run 20 fresh trials per required case. Pair common cases by identical
  workload, demand, faults, cache state and seed. Separately exercise
  the same catalog logic in deterministic simulation: at least 20 Full
  seeds per profile, paired where supported. Keep `direct` and simulated
  `tor` separate. Require identical fresh-process replay per variant.
  Never count requests or replays as independent trials, or compare
  virtual time to machine time.

### Reference-machine limits

Measure the empty owner before the first join. Keep the same separate
share and measure fixture costs outside the owner. After root-only
joins, disconnect clients and observe 60 seconds idle. At 10,000
verified joins require both limits in every trial:

- **At most 2,048 incremental idle bytes per binding.** Divide the
  increase in live allocations over the empty owner by 10,000. Include
  indexes, claims, unused capacity and allocator overhead. Charge any
  catalog capacity allocated at startup too. Exclude only the distinct
  raw cache bytes.
- **At most 4,096 additional resident bytes per binding**, including
  raw bytes. This keeps the owner's total growth under 40 MiB even
  with the 16 MiB cache full.

Report absolute empty, idle, peak and post-leave memory, CPU time,
tasks, descriptors, connections, temporary and share buffers. Check
resources again after churn and drain.

Use one observation per named checkpoint per trial. Report nearest-rank
median and 95th percentile (p95) for each size through 10,000, operation,
owner mode and cache state separately. Time from caller request through
checked result delivery, including local control, except where noted.
Cold means the root and file are absent from cache; warm means an
immediate repeat after a verified read. Confirm both from the trace.
Apply these limits to supported, fault-free operations unless noted.
Score injected errors and expected refusals against their own answers,
not as fast completions.

| Checkpoint | Maximum p95 |
| --- | --- |
| Owner lookup by alias or root, hit and miss, before I/O | 1 ms. Count index comparisons too; no full scan. |
| Account status, one reader's detail, first 128 aliases or end if shorter | 100 ms each, including during a stalled read. Measure full enumeration separately. |
| Time to first page: joined `open` to the entire verified `page-07.txt` and receipt on loopback, not the first byte | 250 ms cold, 50 ms warm. A warm hit makes no peer call. |
| Join through commit; leave through drain | 250 ms each, including leave during a stalled read. |
| Shutdown from `stop` to confirmed release, idle and with work in flight | 1 second. No successful stop with outstanding work. |

### Qualification or no winner

At common supported sizes require **no new failures or extra read
requests or wire bytes** on matched traces. For each common latency
above, allow p95 to rise by at most the greater of 10% of control or
5 ms (0.1 ms for lookup). For simulated first-page p95 allow at most
10% per profile; a zero must stay zero. Report per-reader progress,
waiting, cancellation, peak work, hits, refetches and evictions. Count
[traffic](../../crates/collective-sim-cli/docs/external/traffic-experiment.md)
including failed attempts, separating independent share traffic.

Keep raw counts and times, paired differences, spread and worst trial.
Use [paired analysis](./0008-scorecard-for-evaluating-changes.md#paired-seed-policy-and-separating-signal-from-noise)
for claims of improvement: require a 10% median gain, paired 95%
bootstrap interval excluding zero and Wilcoxon `p < 0.05`. More joins
than the control supports is not evidence of faster reads. Count all
attempts; censor p95 below 95% completion. Report unsupported, missing,
failed or truncated observations with reasons, never as measured zeros.

**Reject on any safety violation**, even in stress: idle membership
traffic or dedicated reader resources, peer calls for local control,
wrong or stale results, accepted corruption, partial output reported as
complete, false absence, lost names, locations or pins, unauthorized
sharing, budget overruns, leaked work or replay drift. Reject missed
required limits or regressions beyond tolerance.

Qualify only if both experiments show correct outcomes, meet all
applicable limits through 10,000 and pass the matched comparisons
through eight. Missing, censored or incomparable required evidence is
inconclusive. **Rejection or inconclusive evidence means no winner.**
Keep eight joins and block rollout in either case. Publish compact
[advisory evidence](./0034-qualifying-scorecard-dimensions.md#the-evidence-contract);
keep raw reports temporary. No Holdout tuning or change to locked
scenarios, profiles, baselines, thresholds or Stage 2.

## Existing work

Keep [#429](https://github.com/timfpark/collective/issues/429)'s slots,
[#430](https://github.com/timfpark/collective/issues/430)'s navigation
and [#431](https://github.com/timfpark/collective/issues/431)'s process
checks intact as the control. These are existing stories, not new
prerequisites for this decision.

| Work | Handoff |
| --- | --- |
| [SCM-2 #500](https://github.com/timfpark/collective/issues/500) | Independently supply versioned workloads and expected answers. |
| [SCM-3 #501](https://github.com/timfpark/collective/issues/501) | After #499 and #429, prototype the opt-in catalog for both drivers within [workspace boundaries](./0007-workspace-layout-and-dependency-rules.md). |
| [SCM-4 #502](https://github.com/timfpark/collective/issues/502) and [SCM-5 #503](https://github.com/timfpark/collective/issues/503) | After #500 and #501, measure real machine costs and simulate contention and traffic in parallel. |
| [SCM-6 #504](https://github.com/timfpark/collective/issues/504) | Review both reports. Record qualify, reject or inconclusive, measured budgets, trade-offs and when to revisit. No automatic promotion. |
| [SCM-7 #505](https://github.com/timfpark/collective/issues/505) | Only after affirmative human approval in #504, integrate the qualified limits and bounded output with #430. |
| [SCM-8 #506](https://github.com/timfpark/collective/issues/506) | After #505 extend #431 in both owner modes. Check above eight routinely and 10,000 verified joins in an opt-in installed-process run. Compare operation counts, not clocks. |

Add scale evidence **beside** [#488](https://github.com/timfpark/collective/issues/488)'s
two-collection task without changing its rubric.
[#432](https://github.com/timfpark/collective/issues/432) stays human-only.
Automated timings do not measure comprehension.
