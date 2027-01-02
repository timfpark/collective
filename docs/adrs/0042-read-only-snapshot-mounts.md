---
title: Browsing joined snapshots with ordinary filesystem tools
description: How to browse larger-than-disk joined snapshots with ordinary tools using verified on-demand reads, OS caching and bounded network activity.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - filesystem
  - cli
  - mounts
  - fuse
estimated_reading_time: 14
subsystems:
  - Filesystem
  - CLI
  - Docs
---

## Decision summary

**Show one directory per chosen reader.** A mount makes those directories
visible to ordinary applications on this account. It is read-only.
Opening a file selects one snapshot for the life of that open file.
Verify every object and byte range against its expected content
identifier (CID) at the userspace boundary before returning it or
admitting it to OS caches. A file we cannot read is not an empty file.
Leaving one reader ends access to it. Unmounting ends the view, not the
joins. Stopping the owner ends both.

**Support larger-than-disk collections with bounded on-demand reads and
verified OS caching.** On a cache miss, mounted reads transparently fetch
only the missing objects and ranges through the host service within
[ADR 0012](./0012-threat-model-and-privacy-goals.md)'s transport privacy
and pool-isolation guarantees. Keep directory listings lightweight (no
eager child fetches), constrain background indexer and thumbnailer probes
with explicit concurrency, bandwidth and prefetch budgets and rate
limits, and offer an opt-in `--offline` (`--local-only`) flag for strict
zero-network browsing. Allow verified-on-ingress OS page, attribute and
entry caching, bounded read-ahead aligned to data-part boundaries and
read-only `mmap`, evicting stale kernel state explicitly on root change,
`leave` and `unmount`.

**Try Linux Filesystem in Userspace (FUSE) first.** The first prototype
([#519](https://github.com/timfpark/collective/issues/519)) and paired
benchmark ([#527](https://github.com/timfpark/collective/issues/527))
evaluate this contract on Linux FUSE above the existing verified reader
and explicit foreground owner. For deterministic measurement, that first
trial scopes its harness to fixed synthetic public snapshots in memory
with modeled wire cost; those harness controls are not limits of the
target mount contract.

**Scope.** [#512](https://github.com/timfpark/collective/issues/512)
chooses one opt-in, non-shipping prototype. **Human merge required.**
This decision installs nothing and authorizes no native run, new command,
driver, listener or service. The [preview](../../crates/collective-cli/docs/external/README.md)
still has no mount or browser endpoint.

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)

## Read a post, then leave the album

The [feedback on #209](https://github.com/timfpark/collective/issues/209#issuecomment-8194805523)
asks for familiar tools, not another shell inside `reader>`. Maya wants
to open a page without copying a library. She also needs to know which
tab to close to end access.

**Proposed future transcript, not commands to run today.** Maya started
`collective host` in terminal A. In terminal B she joined two snapshots
under the local names (**aliases**) `blog` and `photos`. `B` and `P`
abbreviate the full root CIDs shown at review. `view` is a fresh, empty
directory in her private temporary directory. (In the `#519` first trial,
the example snapshots come from an in-memory test source; in the target
mount, cache misses fetch missing objects on demand within mount budgets
unless `--offline` is passed.)

```text
$ collective mount --read-only --at ./view blog photos
DRAFT PUBLIC | Foreground host | On-demand reads (bounded)
blog at B, photos at P. Apps on this account can read and keep copies.
Cache misses fetch within mount budgets (use --offline for zero traffic).
Closing this tab will NOT detach. Attach until unmount, last leave
or host exit? [y/N] y
Attached ./view (mount ID 84). To detach: collective unmount ./view
$ cd view
$ ls -1p
blog/
photos/
$ ls -1 blog/posts
hello-world.html
$ cat blog/posts/hello-world.html
Hello
$ dd if=blog/posts/hello-world.html bs=1 skip=1 count=3 status=none
ell
$ collective leave photos
Left photos. Still reading blog. View and host running. Sharing nothing.
$ ls -1p
blog/
$ cd ..
$ collective unmount ./view
Detached. Still reading blog. Foreground host running.
$ collective stop
Stopped. No host, readers, shares or peer listener.
```

The file is `Hello` and a newline. `dd` reads bytes 1 through 3, without
the newline. Cite **B and `posts/hello-world.html`**. `blog` is neither
part of that path nor a publisher identity. If B contains `photos`,
`blog/photos` means **that child**, never P. An alias matching a share
still names only the reader here. Keep [shell paths](./0035-collection-cli.md#which-blog-did-i-open)
and the prompt unchanged. No colon syntax, new prompt commands or
implicit choice of the only join.

## Why Linux first?

| Choice | Benefit | Cost or reason to wait |
| --- | --- | --- |
| [Linux FUSE](https://docs.kernel.org/filesystems/fuse/fuse.html) | The kernel asks an ordinary process for names, attributes and byte ranges. We can observe and interrupt requests without creating local copies of files. | Requires an approved user mount facility. Crossing into the process costs time on each request and open files can delay removal. |
| [macOS FSKit](https://developer.apple.com/documentation/fskit) | Native Finder access through a user-space filesystem. | Needs a compatible macOS and Xcode, a packaged and signed app extension, user approval and tests across extension and owner lifetimes. Finder probes need separate measurement. |
| [Windows WinFsp](https://winfsp.dev/doc/WinFsp-Tutorial/) | A user-mode filesystem can handle opens, enumeration and reads for Explorer. | Requires an installed driver and Windows toolchain. Prove account isolation, name matching and handle cleanup on Windows first. |
| [Windows Projected File System (ProjFS)](https://learn.microsoft.com/en-us/windows/win32/projfs/cache-state) | An optional Windows feature can present names before content arrives. | Its local placeholders, downloaded files and local changes can outlive the reader. A poor fit for a disposable read-only view without persistent placeholders. |
| Browser or WebDAV (web access through a file manager) | No filesystem driver to install. | Adds a local server, browser security and client caching problems. A browser alone does not give `dd` a path. Defer both. |

Keep `collective ls` and `collective open` as the driver-free path.
Exporting a whole directory instead would fetch unrelated files, need
space for them and leave a second tree after `leave`.

## Who can open the view?

Attach **one** view to the account's existing foreground host or
standalone `join` owner through [account-only control](../../crates/collective-cli/docs/internal/README.md#account-only-control).
Check the operating system (OS) user at both ends. Never start or
replace an owner, attach to a share or accept control from a peer.

1. Require a nonempty list of distinct, active, fixed joins (fixed public
   joins in the `#519` prototype harness). Resolve exact aliases once.
   Show the owner, destination, names, full roots, audience, network mode
   (bounded on-demand fetch or `--offline`) and lifetime. Default to
   **no**. Recheck the same owner, join identities, names, roots, network
   mode and destination at confirmation. Refuse any change. No mount on
   `join`, restart or reconnect. Later joins are not added.
2. Use a temporary mount point under an account-owned `0700` directory.
   Check ancestors, ownership, emptiness and directory identity without
   following links. Refuse replacements, existing mounts and overlap
   with working folders or account state. Bind cleanup to that directory
   and the resulting mount ID, not a path string. Show the ID in the
   receipt and in local `status` alongside the path, owner and readers.
3. Require `ro,nodev,nosuid,noexec,default_permissions`. No `allow_other`
   or `allow_root`. Check the caller's user ID on every access. Expose
   only directories (`0500`) and regular files (`0400`) owned by that
   account. No writes, truncation, creation, deletion, rename, links,
   devices, permission changes or saved attributes.

**Fetch cache misses on demand, within explicit privacy and rate limits.**
Collections in Collective can be far larger than local disk
([ADR 0001](./0001-decentralized-local-first-storage.md),
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)); a user
may pin only a few shards locally while browsing the whole tree. On a
cache miss, the mount transparently fetches only the missing objects or
byte ranges needed for the active request through the host service.
Every fetch stays strictly inside that join's already-authorized peer
pool and [ADR 0012](./0012-threat-model-and-privacy-goals.md) transport
mode — preserving Tor-only circuit isolation, never silently falling
back to direct connections, never widening discovery or network scope
and never dialing for a join that has no authorized remote source.

A file manager's thumbnailer, a search indexer and a user opening a
photo issue identical filesystem calls. Do not guess intent from the
program name. Instead:

- Keep `readdir` lightweight: verify only the directory object itself,
  with **zero eager child fetches**.
- Constrain mount-driven remote work with explicit **concurrency,
  bandwidth and prefetch budgets and rate limits** (with conservative
  defaults configurable at attach). Charge every request, including
  failed probes, and shed excess bursts with `EAGAIN` without starving
  cancellation or control.
- Offer an explicit `--offline` (alias `--local-only`) flag for strict
  zero-network browsing. Under `--offline`, any cache miss makes zero
  peer requests and returns `EHOSTUNREACH` (never `ENOENT`), letting a
  user inspect strictly retained or cached data with zero network
  activity.

Mounting never authorizes uploads, sharing, announcements, publication,
offline retention beyond the evictable cache or storage donation (`0 B`).
Save no mount approvals, indexes, draft objects or session state, and
never promote a draft to a durable edition. Other apps can keep copies,
thumbnails or recent-file lists outside the mount; detaching cannot
recall them. For the separate `#519` prototype harness, keep the narrow
[draft preview restrictions](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception)
(synthetic fixed public fixtures with no live off-machine dialing or
new peer listeners).

## One reader behind every tool

Keep the portable contract above the [verified path reader](../../crates/collective-fs/docs/external/README.md#reading-a-path)
in `collective-fs` (deterministic contract). The session owner supplies
lookup, attributes, directory iteration, open, range read, cancel and
close through opaque handles. The adapter translates OS requests and
errors, not schemas. No second resolver or way to request an arbitrary
CID. Only the application interprets files. Storage, host and transport
see bare CIDs and raw objects, not paths or read keys.

Under [ADR 0007](./0007-workspace-layout-and-dependency-rules.md),
confine OS dependencies to `collective-mount`, an `implementation`
library with `runtime = "isolated"` outside `workspace.default-members`.
Only `collective-cli` wires it through a non-default feature. No sibling
implementation dependencies, even in tests. No driver in the simulator
or ordinary builds. Any future native shim stays outside `crates/`.

### Names and open handles

The top directory lists only the approved, still active bindings, in
unsigned byte order, without reading any snapshot. Use the
[alias rules](./0028-browsing-joined-collections.md#which-bytes-does-a-name-select)
including the 32-byte limit and collision check ignoring ASCII case.
Match the displayed spelling exactly. Never invent a second suffix.

Below an alias apply [ADR 0018](./0018-read-only-filesystem.md#names-and-confinement)
to stored and requested names. Validate each component relative to its
bound parent and the accumulated path before lookup. Enforce the draft
ASCII rules, 255-byte names, 64 components and 4,096 path bytes.
Reject absolute or drive paths, empty components, `.` and `..`, controls,
backslashes and links. Never fold case on lookup, normalize Unicode,
truncate or pass a snapshot path to the OS. Reject the entire directory
on unsorted, case-colliding or unrepresentable names. The shell's
`cd ..` above is local OS navigation, not a parent reference the reader
can follow.

- **Lookup and open:** bind the node and handle to the owner instance,
  view, unique join generation, authorized source, verified directory
  root and relative path. Check the final kind and keep the verified
  file or directory. Never look up the alias again to answer a read.
  A local alias rename moves the name, not the handle. Do not recycle
  node or handle identities into a different binding.
- **Iteration:** at directory open, verify the whole bounded directory
  before returning any entries. Return names and declared kinds only,
  in stored order. Resume by position in that handle's immutable list;
  advance only for entries that fit. Reject foreign positions. Invalidate
  an open top-level list on rename or removal: reopen to see the new
  names. Never splice lists or silently skip entries.
- **Root change and alias updates:** test a permitted selection change
  from R1 to R2 with a reader double. On a root change or top-level
  alias rename, push explicit FUSE kernel cache invalidations
  (`notify_inval_entry` on the affected parent or top-level alias entry
  and `notify_inval_inode` on affected directories) so cached positive,
  negative and attribute entries are evicted immediately. New lookups
  see R2; reject a stale lookup at open rather than retarget it.
  Already open directories and files stay on R1's immutable inode and
  root while authorized. If needed R1 bytes are evicted and cannot be
  fetched from the authorized source (or `--offline` is set), fail
  rather than substitute R2. [Following](./0037-fixed-and-following-readers.md#select-once)
  is not part of the prototype. Leaving revokes access even to R1.

### What may a listing fetch?

`readdir` (list names) needs just the path and directory, **zero child
objects**. Disable combined listing and attribute requests (`READDIRPLUS`)
so directory enumeration does not eagerly trigger per-child file lookups.
An individual lookup or `stat` can need the file object for its checked
length, including inline content, but no data parts. Never guess zero.
Report synthetic, fixed timestamps, not publication dates. Do not
update access times or create side files.

`ls -l`, Finder, Quick Look, thumbnailers and search indexers can ask
for attributes or open every child separately. Charge each request,
including failed probes, against the mount's concurrency, bandwidth and
prefetch budgets. Treat `.DS_Store` as an ordinary name if present.
Reject writes to it and extended attributes.

### Verified OS caching, bounded read-ahead and read-only `mmap`

Mounted fixed snapshots are content-addressed and immutable, so any
directory entry, attribute or byte range verified in userspace against
its expected CID at the FUSE ingress boundary cannot go stale for that
snapshot root. Using the OS page cache and bounded read-ahead hides
network latency on larger-than-disk sequential reads, avoids repeated
userspace round trips on hot data and supports `mmap`-based viewers and
tools.

- **Page, attribute and entry caches:** Enable FUSE kernel page caching
  (do **not** force [direct I/O](https://docs.kernel.org/filesystems/fuse/fuse-io.html)),
  attribute caching and positive entry caching for verified nodes, and
  allow bounded negative entry caching **only** for proven misses from a
  verified directory. Never cache transient unavailability
  (`EHOSTUNREACH`, `ETIMEDOUT`, `EAGAIN`) or failed verifications (`EIO`)
  as negative entries, and never admit unverified bytes into the kernel
  cache. Bind cached kernel state to non-recycled node IDs tied to the
  join generation.
- **Bounded read-ahead:** Enable kernel read-ahead with an explicit
  ceiling (`max_readahead`) tuned to Collective's data-part boundaries
  (for example, aligned to the snapshot's part size, up to 1 MiB) and
  governed by the mount's prefetch and bandwidth budgets. That pipelines
  sequential reads without runaway over-fetching across large remote
  files. Under `--offline`, read-ahead satisfies only locally cached
  parts and never triggers peer fetches.
- **Read-only `mmap`:** Support read-only memory mappings (`PROT_READ`,
  private or read-only shared) backed by the verified kernel page cache.
  Writable shared mappings are rejected by the read-only mount (`EACCES`
  or `EROFS`).
- **Explicit invalidation:** Evict kernel caches proactively with
  `notify_inval_entry` and `notify_inval_inode` on root change, alias
  rename, `leave` and `unmount` rather than disabling OS caching globally.

### How much can a read return?

1. Check authority on open and on every userspace request, including
   reader-cache hits. Reuse raw objects only by the expected CID reached
   on **this** path. Verify exact bytes against that CID before parsing,
   admitting to the reader cache or delivering into the OS page cache.
   Check the envelope, public codec, schema, names, kinds, lengths and
   agreement of required references with visible links. Neither a cache
   hit nor a shared object grants another path. Never consult the
   serving store.
2. Negotiate a bounded `max_read` (at most 128 KiB per OS read request)
   and part-aligned `max_readahead` (tuned to data-part boundaries, up
   to 1 MiB). The kernel may split larger reads or issue bounded
   read-ahead within the prefetch budget. Reject negative offsets,
   overflow and oversized requests before allocation. For a verified
   length `L`, return zero bytes for zero count or offset at or beyond
   `L`. Otherwise request `[offset, min(offset + count, L))` in decoded
   bytes, fetching missing parts on demand unless `--offline` is set.
   Verify **every intersecting part in full** before slicing in file
   order.
3. Return the exact range or an error, never padding, a hole or early
   end of file (EOF). A failed request releases no prefix. Earlier
   successful requests may already have reached the application; they
   do not verify the rest. [CLI `open`](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures)
   still verifies the whole file before writing anything.

Share the [eight joins, two simultaneous reads and 16 MiB evictable
cache](./0028-browsing-joined-collections.md#reading-status-and-bounding-memory)
with the CLI. Count work through delivery. Limit the view to 64 open
handles, 4,096 live nodes and 8 MiB of bookkeeping including retained
metadata. Allow 32 MiB of temporary buffers, five seconds per active
request (subject to tighter reader limits) and explicit remote fetch
concurrency, bandwidth and prefetch budgets. Reserve before use, reject
excess work with `EAGAIN` without queuing and keep cancellation and
control available.

## Failures and recovery

Preserve the reader's cause in account-local `status` with the affected
alias, root and next action. Keep host logs to counts. Use these Linux
errors; other adapters must preserve the distinctions.

| Condition | Error and next action |
| --- | --- |
| Name missing from the active view or a fully checked parent | `ENOENT`. List again and check exact spelling. Only the latter proves absence in a snapshot. |
| Missing proof, disconnected source, peer `NotFound`, or cache miss under `--offline` | `EHOSTUNREACH`, not `ENOENT`. Never cache as a negative entry. Restore access to the same snapshot (or drop `--offline` / fetch via CLI). A deadline gives `ETIMEDOUT`. |
| Wrong raw bytes, malformed verified entity, link or length mismatch | `EIO`. Discard bad bytes. Distinguish corruption from a writer error; check the source or request a corrected edition. |
| Unsupported codec, schema or platform operation | `EOPNOTSUPP`. Use a compatible reader, not a weaker check. |
| Invalid component, range or position; wrong kind | `EINVAL`, `ENAMETOOLONG`, `EOVERFLOW`, `ENOTDIR` or `EISDIR` as applicable. Correct the request. |
| Unauthorized access or mutation | `EACCES` or `EROFS`. No retry with more privilege. |
| Busy, rate-limit or prefetch budget exhausted, interrupted or invalidated | `EAGAIN`, `EINTR` or `ESTALE`. Retry within budget or reopen an authorized name. |

On interruption cancel just that request, including source work. Reply
once. Recheck authorization and cancellation after waits and guard final
delivery and cache insertion against withdrawal. Discard late results.
On close free the handle and its claims after outstanding work drains.

- **Leave:** remove the name, revoke authorization for that join in
  userspace, push `notify_inval_entry` for the removed top-level alias
  and `notify_inval_inode` for every live inode belonging to that join
  (evicting cached attributes, directory entries and kernel page-cache
  pages, including pages backing read-only `mmap`), invalidate its
  handles and cancel and drain that join's work before acknowledging or
  reusing the alias. Old handles can close but cannot read or fault new
  pages from cache. A replacement needs fresh approval. Other readers
  and separate shares continue. Detach when the last exposed reader
  leaves. The standalone owner exits only when its last join ends.
- **Unmount:** revoke the view, issue `notify_inval_entry` and
  `notify_inval_inode` for active bindings so cached entries and pages
  are evicted during teardown, drain callbacks, disconnect and verify
  removal before reporting success. Keep joins and shares. Ctrl-C or
  terminal loss at the owner ends everything it owns. `stop` ends all
  account sessions. Roll back a failed attach the same way. Neither a
  lost reply nor a crash proves removal. Never replay against a new
  owner.
- **Busy or crashed:** report `UNKNOWN` if cleanup is uncertain. Keep
  access closed. Close applications holding open files or `mmap`
  mappings, leave the directory in all shells, check `status` and retry
  detach. After owner death a disconnected mount can return `ENOTCONN`.
  Check the recorded mount ID, type, path and owner with `findmnt`
  before using `fusermount3 -u` on that exact mount as its owner. Verify
  absence before removing only the original empty directory. Never
  force, lazily detach or delete through it. Stop for human help if
  identity is uncertain. [Stale socket recovery](../../crates/collective-cli/docs/external/README.md#after-a-crash)
  is not an unmount. Restart empty.

### A browser is not an automatic escape hatch

This section governs only a read-only file-browsing fallback. If
separately approved later, require explicit attachment to the same
account, aliases, roots, limits and lifetime. Loopback is **not** account
authentication. Bind only `127.0.0.1` or `[::1]` on an OS-assigned port.
Require account-private handoff of a fresh random session token, exact
`Host` and `Origin` checks and authorization on every request, including
ranges and reuse. No tokens in URLs, logs or persistent storage. Refuse
clients that cannot enforce the boundary.

Allow read-only `GET` and `HEAD`, and only bounded, nonrecursive
metadata queries for WebDAV. Reject ambiguous escapes, cross-origin
access, redirects, writes and administration. Within this fallback,
render untrusted content as inert text, not active pages. Disable HTTP
and browser disk caching. Cancel reads and revoke access on leave;
invalidate the credential and close the listener on detach or owner
exit. No extension of peer permissions. Serving active web applications
to a browser from the standalone host is out of scope for this ADR — not
permanently ruled out — and requires a separate future ADR covering
origin isolation, subresource authentication and execution boundaries.

## Verification and handoff

These are follow-ups, not prerequisites or results. No change to
formats, links, saved editions or [working folders](./0023-working-folders-and-local-editions.md#why-start-with-ordinary-folders).
[#333](https://github.com/timfpark/collective/issues/333) stays on hold:
it needs a separately approved writable overlay with recoverable local
edits and explicit removals, not a comparison against cached entries.
Publication and following work (PW D) still requires human triage.

**Target contract vs. first-trial harness.** The sections above define
the target read-only mount contract: transparent on-demand fetching on
cache misses through the host service within ADR 0012's transport
privacy and pool-isolation guarantees, explicit concurrency, bandwidth
and prefetch budgets, `--offline` opt-in, verified-on-ingress OS page,
attribute and entry caching, bounded read-ahead, read-only `mmap` and
explicit FUSE invalidation (`notify_inval_entry` / `notify_inval_inode`).
The `#519` and `#527` first trial below deliberately scopes its harness
to fixed synthetic public fixtures in memory with an in-memory test
source and modeled wire cost so runs stay deterministic, isolated and
repeatable without live peer infrastructure. Those harness controls
govern the first trial only; they are **not** permanent restrictions of
the mount architecture.

### Native prototype

[#519](https://github.com/timfpark/collective/issues/519) exercises the
mount contract in a scoped trial harness with fixed fixtures, **not** a
general shipping mount command. In normal tests use a contract double.
Check exact limits and one over, traversal, case collisions, overlapping
names and CIDs, small directory buffers, empty files, short tails,
parallel reads, root changes and failed proofs. Test transparent
on-demand fetching on cache misses against the test source, strict
zero-fetch under `--offline` (`EHOSTUNREACH`, not `ENOENT`),
concurrency, bandwidth and prefetch rate-limit enforcement under
simulated indexer bursts, verified-on-ingress OS caching (ensuring
corrupt bytes and `EHOSTUNREACH` never populate kernel caches), bounded
part-aligned read-ahead, read-only `mmap` (and rejection of writable
shared mappings) and explicit FUSE invalidation (`notify_inval_entry` /
`notify_inval_inode`). Race a blocked read with cancellation, leave,
reuse, unmount and owner loss. Check survivors, stale handles, rejected
writes, released resources, evicted kernel caches and zero late output
or cache changes.

Require a consenting operator on an approved disposable Ubuntu 24.04
LTS x86-64 desktop, Linux 6.8, existing `/dev/fuse` access, FUSE 3
user mounts (`fusermount3`), `findmnt`, the [pinned Rust toolchain](../../rust-toolchain.toml)
and a reviewed, locked Rust `fuser` build. Require explicit build and
run opt-ins. No personal data, installation, elevation, policy changes
or privileged cache flushes. Verify mount flags, denial to another
account, read-only `mmap`, FUSE cache invalidation on leave and root
change, interruption, busy and crash recovery and clean removal on the
actual kernel. If unavailable, record **pending human verification**. A
mock cannot pass this gate. Stop for review rather than switch drivers.

| Tool or application | Required native task or limit |
| --- | --- |
| GNU `ls`, `stat`, `cat`, `dd` and read-only `mmap` verifier | List both aliases and album, check kind and exact size, compare whole files, positioned reads (including EOF) and read-only `mmap` pages, and confirm writable shared `mmap` fails. |
| GNOME Files and GNOME Text Editor | Browse directories and read the post as text without saving. Use a disposable profile. Record thumbnail, index, metadata and attempted write activity separately. |
| Finder, Spotlight, Explorer, browser and WebDAV clients | Not supported by this trial. Replay their probe patterns in doubles only. No editing or media playback claim. |

### Paired browsing experiment

[#527](https://github.com/timfpark/collective/issues/527) compares the
real mount with the ordinary verified CLI reader. Reuse
[#475](https://github.com/timfpark/collective/issues/475)'s
[personal web workload and accounting](../../crates/collective-sim-cli/docs/external/filesystem-experiment.md#personal-web).
Use `personal-web-tiny` for checks and `personal-web` for the decision.
Keep the original paths **below** an alias, e.g. `web/blog/posts/hello-world.html`.
Match the fixture and policy fingerprints, ordered requests, roots,
reachable bytes, budgets and faults. Check both arms against the same
expected names, kinds, lengths, bytes and errors. Use the same reader's
range API where the CLI has no range flag. Do not time a whole-file
pipe as a seek.

As a **first-trial harness control** for deterministic comparison, give
both arms the same in-memory test source with no live peer networking.
On cache misses, exercise the mount's on-demand fetch path against that
source and count the encoded requests and replies — including bounded
read-ahead fetches, retries and failures — as **modeled wire cost**, not
live traffic. Keep source memory separate from the 16 MiB reader cache.
No new peer service or larger preview share. Report native wall time
separately from direct and simulated Tor runs. Repetitions on one
machine are not independent network seeds.

Use 20 fresh matched pairs per case, alternating order. Separate setup,
join, attach and teardown from steady reads. Run **cold-cache baselines**
(`one_shot` and `cold_list`) on a fresh mount instance per pair with
empty reader caches and empty mount-scoped kernel caches; check the
trace, including root eviction after join. Label residual host
buffering, never claim cold disk. Warm only the parent for
`after_listing`. Evaluate **OS caching and bounded read-ahead**
alongside those cold baselines rather than banning them:

- For `repeat`, keep verified OS page, attribute and entry caches active,
  require zero source requests and measure both kernel-cache latency and
  userspace round-trip savings against the matched reader.
- Measure sequential (`music_playback`), short-prefix (`music_prefix`)
  and scattered (`video` seeks) workloads **both** with bounded
  part-aligned read-ahead enabled and with read-ahead disabled, reporting
  latency and throughput gains beside modeled wire amplification and
  extra prefetch requests.
- Include an `--offline` control confirming zero source requests and
  `EHOSTUNREACH` on misses, plus an invalidation check confirming
  `notify_inval_entry` / `notify_inval_inode` evicts cached entries and
  pages on `leave` and root change.
- Never label a failed warmup warm.

**Trial limits, not scorecard floors.** Time from the caller's request
including lookup until verified output reaches it. Compare each operation
and cache state separately. Apply warm limits separately after listing
and on OS-cached repeat. Use the 95th percentile (p95) for latency.

| Work | Practical limit on the reference machine |
| --- | --- |
| Album: first 32 names, all 256, hit and proven miss | Each within 250 ms cold and 50 ms warm. Listing fetches no children. |
| Original, corrected, prepended and restored blog | First verified byte within 250 ms cold and 50 ms warm. Primary comparison: on the cold original post, p95 of paired extra time over the verified reader at most 50 ms. |
| Music: 8 MiB plus 17 bytes in 1 MiB windows | Report first byte, first window and throughput both with and without bounded read-ahead. Median throughput at least 8 MiB/s and half the matched reader's. |
| Video: 16 scattered 64 KiB seeks and every odd MiB crossing | Each group within 150 ms cold and 50 ms warm. Without read-ahead, at most two distinct data parts per seek; with bounded read-ahead, report any extra prefetched parts and verify they stay within the prefetch budget. |
| Memory | Peak resident memory of the reader and adapter at most 96 MiB above the matched control. Report source, application and kernel page-cache costs separately. |
| Amplification | On fault-free cold reads without read-ahead, at most 1.1 encoded bytes per useful byte for music and 33 for video seeks (two 1 MiB parts plus framing), with no extra source requests over the matched reader. With bounded read-ahead enabled, report music and video amplification separately and keep prefetch strictly within the configured part-aligned budget. |

Report raw counts for listings and misses. Credit useful bytes only for
complete verified requests. Include failed attempts in costs. Withhold
the album proof or file, corrupt the second part of a seek and drop a
first attempt. Check the photo rename, undo and original citations.
Keep 257 names and 257 parts unsupported, not smaller or zero-time runs.

Record build, machine, OS, driver and application versions, commands,
seeds, cache and read-ahead settings, cache evidence, task outcomes,
processor time, peak memory, requests, bytes, medians, p95, spread and
failures. Keep background activity visible in totals and separately.
**Reject** any wrong or mixed bytes, false absence, unauthorized access,
write, unexpected live network traffic outside the test harness (or any
source fetch in `--offline` or `repeat`), stale kernel cache read after
invalidation, residual mount or breached limit. **Eligible** requires
all expected outcomes and limits on real hardware. Missing, buffered-only
or incomparable evidence is **inconclusive**, not a pass. Keep raw
reports temporary and evidence [advisory](./0034-qualifying-scorecard-dimensions.md).
No Holdout tuning, change to locked controls, stage activation or
rollout.
