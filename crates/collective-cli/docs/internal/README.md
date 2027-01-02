# Inside `collective-cli`

The [public preview](../external/README.md#commands-and-exit-codes) keeps
readers and up to four separately confirmed shares in memory on loopback.
[Protected storage](../external/storage.md) is independent of the preview.
`create` registers a working folder. **Saves are internal only.**

| Task | Implementation | Tests |
| --- | --- | --- |
| [Join a reader](#joining-and-dispatch) | [`Readers::prepare`](../../src/session/readers.rs) stages the [verified root](../../src/session/reader.rs) before `Readers::commit` binds a new alias. | [Standalone and attached joins](../../src/session/tests/join.rs) |
| [Rename or leave one reader](#session-lifetime) | [`Sessions::dispatch_selected`](../../src/session/readers.rs) changes only the selected binding. Only the last leave ends a standalone reader. | [Renaming, cancellation and alias reuse](../../src/session/tests/multi.rs), [share stays active](../../src/session/tests/serve.rs) |
| [List a directory or open a file](#joining-and-dispatch) | [`Joined::list`](../../src/session/reader.rs) and [`open::read`](../../src/session/open.rs) | [Listings](../../src/session/tests/join.rs), [joined and one-shot reads](../../src/session/tests/open.rs) |
| [Share a snapshot](#sharing-and-withdrawal) | [`share::review`](../../src/session/share.rs) checks the [frozen directory](../../src/session/share/tree.rs) before the [catalog](../../src/session/share/catalog.rs) can activate a [peer listener](../../src/session/share/peer.rs). | [Import limits](../../src/import/tests.rs), [consent and withdrawal](../../src/session/tests/serve.rs), [grant isolation](../../src/session/share/catalog/tests.rs) |
| [Choose or stop the session owner](#account-only-control) | [`registry::select`](../../src/session/registry.rs) and [private control](../../src/control.rs) | [Ownership and shutdown](../../src/session/tests.rs), [socket safety](../../src/control/tests.rs) |
| [Manage protected storage](#protected-storage) | [`storage::run`](../../src/session/storage/mod.rs) | [Consent, locking, rotation and retirement](../../src/session/storage/tests.rs) |
| [Register the caller's folder](#working-folders) | [First use and registration](../../src/session/storage/create.rs) | [Separate decisions, reopen, conflicts and unchanged sessions](../../src/session/storage/tests/creating.rs) |
| [Review publisher authority (internal only)](#publisher-identity) | [Publisher owner](../../src/session/storage/publisher/mod.rs) | [Isolated custody, release and recovery](../../src/session/storage/tests/publishing.rs) |
| [Review a working folder (internal only)](#reviewing-the-whole-folder) | [`Base::read`](../../src/working_folder/review/base.rs), then [`ReviewFolder::review` and `Review::revalidate`](../../src/working_folder/review.rs) | [Offline base, exclusions and changed files](../../src/working_folder/tests/review.rs) |
| [Save or check an interrupted save (internal only)](#saving-and-recovering) | [Save coordinator](../../src/session/storage/save.rs) and [caller review](../../src/session/storage/save/review.rs) | [Concurrent decisions, interruptions and exact retained bytes](../../src/session/storage/tests/saving.rs) |
| [Check the walkthrough](#walkthrough-evidence) | [Action counter](../../tests/walkthrough/task/mod.rs) and [recorder](../../tests/walkthrough/evidence.rs) | [Synthetic traces](../../tests/walkthrough/task/tests.rs), [installed binary](../../tests/walkthrough.rs) |

The [mount trial example](../../examples/mount-trial.rs) is outside this
dispatch table. The non-default `mount-trial` feature wires
[the isolated adapter](../../../collective-mount/docs/internal/README.md)
to fixed in-memory fixtures, not to `Readers`, account control, storage or
the peer listener. Never run a native mount as part of automation.
The [benchmark coordinator](../../examples/browsing/mod.rs) accepts
only reviewed [plan digests](../../examples/browsing/plan.rs). Use
[the reader check](../../../collective-sim-cli/docs/external/mount-benchmark.md#check-without-a-driver)
for the JSON handoff. Each [native arm](../../examples/browsing/native.rs)
has a fresh process for peak RSS. Keep [operator tasks](../../examples/browsing/native/operator.rs)
and consent outside the [caller clock](../../examples/browsing/measure.rs).

The non-default `membership-trial` feature adds a [private release worker](../../src/session/readers/trial.rs)
for the [SCM-4 driver](../../../collective-sim-cli/docs/external/membership-benchmark.md).
Keep this build out of packages. Only the trial invocation uses the fresh
private working directory as its account. It never calls registry discovery
or changes `COLLECTIVE_CONTROL_DIR` handling. The [access adapter](../../src/session/readers/trial/access.rs)
uses `Readers` or the experimental catalog with the same checked loopback
inputs. The driver can confirm only the fixed synthetic `notices` tree.
The worker pauses after the final drain for sampling; it is not the
interactive prompt or a new persistence mode.

## Command dispatch

Follow [`parse_command`](../../src/main.rs) into
[`session::run`](../../src/session.rs) for local operations. The entrypoint
handles help and version before any session setup. Keep these paths
independent of storage, networking, host discovery and the simulator.
Reject unexpected arguments before writing any result. Never echo
rejected input, even in diagnostics.

Shell and [prompt](../../src/session/prompt.rs) strip a single `--verbose`
token before parsing the command. Keep it local to the caller, not in
the control or peer protocols. A standalone prompt inherits its owner's
setting. Send extra details to stderr, never into the requested result.
Keep consent, privacy limits, verification and recovery instructions in
the [short view](../../../../docs/adrs/0035-collection-cli.md#short-output-safe-decisions).

The [public link codec](../../../collective-fs/src/draft/link.rs) is
[re-exported here](../../src/link.rs) for publishers and readers.
Use `PublicLink` for both; never let a
URL library normalize the input or resolve a hostname. The parser checks
the draft CID format, not the object's contents. Verify the root bytes
before binding a local alias. The [codec tests](../../src/link/tests.rs)
cover aliases and input boundaries. Reject Tor-only policy in either
process before direct access, including connection reuse.

The [process tests](../../tests/cli.rs) exercise the executable and check
exit codes and the two output streams separately. They and the walkthrough
use the [isolated command builder](../../tests/support/profile.rs).
During [local coverage](../../../../docs/check-timing.md#measure-coverage-separately)
only the absolute `LLVM_PROFILE_FILE` destination passes through environment
clearing. Record child IDs in the parent and wait for exits. For deliberate
crash recovery, both the session tests and walkthrough use `Running::crash`
to [verify the kill](../../tests/support/crash.rs) and record the harness
and process ID. Never use `drop` to simulate a crash: cleanup kills still
make coverage partial. Follow
[ADR 0019](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
when adding commands.

## Working folders

The [shared registry](../../../collective-working-folder/src/lib.rs) models
[ADR 0023](../../../../docs/adrs/0023-working-folders-and-local-editions.md#which-folder-and-which-changes)
on Linux and macOS. The [review](../../src/working_folder/review.rs)
borrows this in-memory view, not the session registry. Only a protected
account owner can reconstruct it from the [catalog](../../../collective-working-folder/docs/external/README.md).
The preview neither opens an account store nor persists its draft snapshots.

- For [`create`](../../src/session/storage/create.rs), reject overlap with
  account, enrollment and control paths before setup. For an apparently
  unused location, check the provider with the selected owner before
  `offer_setup`. The probe cannot initialize storage. Keep the same
  private stream through review, vault confirmation and registration.
- Only after verifying storage, borrow the checked catalog's locations
  for an in-memory binding. Review against `Base::empty()`. Release the
  write gate while the caller decides. On approval, recheck the store,
  directory, exclusions and exact bytes, then `Catalog::register` checks
  current conflicts and flushes just the binding. Discard the snapshot.
- Capture `Directory::current()` in the caller. Keep a directory handle
  and recheck the device and inode at the resolved location without following
  links. Even an empty replacement is a different folder. Reject overlap
  with other roots or the supplied account-state directory.
- Only `Ok(None)` means outside. Stop on an ambiguous or inaccessible
  registry. The caller's subdirectory is relative to the selected root;
  it never narrows the collection or changes where edition paths start.
- Set exact exclusions once. Check names from the root, stopping at an
  excluded component. Don't read ignore files or configuration from the
  tree. A scope check doesn't authorize a later open: keep using checked
  names and directory handles. The [fixtures](../../src/working_folder/tests.rs)
  exercise moves, replacements, link swaps and fixed boundaries.

### Reviewing the whole folder

1. Load the [base](../../src/working_folder/review/base.rs) from the
   owner's protected `LocalStore` or pass a host's local-only reader to
   `Base::read`. Verify the public v1 commit and the
   [complete v1 tree](../../../collective-fs/docs/external/README.md#offline-public-filesystem-v1)
   locally, even for a proposed deletion. Only use `Base::empty()` when
   there has never been an edition, not after a failed read.
2. `ReviewFolder::review` resolves the caller and runs the bounded
   [importer](#local-directory-import) from the registered root. Check
   names, collisions and links **before** skipping excluded subtrees.
   A saved entry at an exclusion boundary means the base and binding
   disagree: stop rather than silently dropping or including it.
   Only a complete scan can propose removals. The report lists changes
   by root-relative path, with short text comparisons, file sizes and a
   separate list of fixed exclusions.
3. Allow **4,096 included entries below the root and 16 MiB of file
   contents** per tree, before deduplication. Apply these temporary limits
   independently to the base, proposal and repeated checks. Reject excess
   input, never truncate. Encoded bytes can exceed 16 MiB. Never select
   draft codecs, the preview store or its per-directory cap here.

### Saving and recovering

- [Save](../../src/session/storage/save.rs) uses the same [account owner](../../src/session/storage/owner.rs)
  standalone and attached. Keep `Directory::current()` open at the caller.
  Send the physical path, device and inode, operation ID, note and storage
  options, not files. The owner checks the directory and catalog, reads
  the base and freezes the proposed bytes. A note alone is not an edit.
- Release the gate before [asking the caller](../../src/session/storage/save/review.rs).
  The [private exchange](../../src/control/storage.rs) carries the complete
  review in frames of at most 16 KiB, including removals and fixed exclusions.
  Approval names that exact review. No confirmation means no write.
- Under the gate again, check for a recorded outcome first. Recheck the
  folder, binding revision, base, pending tip and exact contents. Use
  `Catalog::prepare_save` on the clean store. Check both space limits for
  the full batch. Stage the original objects children first, the
  [public commit](../../src/working_folder.rs), its own pin, the numbered
  receipt, binding and tip. Only one `LocalStore::flush` makes them durable.
  Never call the host's separately flushing commit path. Later edits stay
  pending. No signing, publication, peer calls or sharing.
- Drop a failed batch with its handle before releasing the gate. On
  `OutcomeUnknown`, block writes and reclamation until
  [store recovery](../../../collective-storage-fs/docs/internal/README.md#account-store)
  rechecks the durable decision and repeats the barriers. A ticket is
  for lookup only. Verify the catalog and selected filesystem locally
  before reporting the old or new edition. Never retry a lost reply.

### Other local edition reads

These are wiring examples, not preview commands.
Pass a [local reader](../../../collective-host/docs/external/commit.md#local-only-reads)
instead of the network-capable host. The [in-memory example](../../tests/local_editions.rs)
opens namespaced draft commits and their filesystem roots offline.

- `history`: call `local.walk_commit_history` from the folder's tip
  with explicit commit and depth limits. Report gaps and
  truncation separately. Never infer edition numbers from walk positions.
- `open --edition <n>`: resolve the saved number to its exact commit CID.
  Call `local.read_commit` and pass its `commit.data_root().clone()` to
  the [filesystem reader](../../../collective-fs/src/draft/reader.rs).
  For every bare CID return `local.fetch_object_bytes(cid).await?.raw_bytes`.
  The filesystem checks each reference, codec, schema and required link.
  A fetch failure is not an absent name or a reason to try a newer edition.
- For [#361](https://github.com/timfpark/collective/issues/361),
  `share --edition <n>` will be another **source** for the
  [same catalog](#sharing-and-withdrawal), not a second list of grants.
  The protected store owner must resolve that public edition locally
  and verify **every** directory, file and data part before review.
  Reject private or incomplete trees. Reuse reservation, confirmation,
  exact membership and withdrawal with the authenticated durable route,
  never the draft listener. A commit grants no permission. Exclude the
  commit, notes, parents and working files.

## Local directory import

On Linux and macOS the [importer](../../src/import.rs) passes relative
names and exact bytes to the [snapshot builder](../../../collective-fs/src/draft/snapshot.rs).
Include hidden entries and empty directories. Leave out the source
directory's own name, timestamps, permissions and other OS metadata.
The caller uses the verified input names and lengths for the consent
prompt, never a separate listing of the live tree. `share <directory>`
still captures all entries, without working-folder exclusions.

- Use the [shared open helpers](../../../collective-working-folder/src/handles.rs)
  without following links. Open children
  by one checked name relative to the parent handle, never by rebuilding
  an OS path. Reject special files, links and filesystem crossings.
- Enforce [draft limits](../../../../docs/adrs/0018-read-only-filesystem.md#limits-for-the-first-draft)
  during traversal. Allow up to 4,096 entries below the root and 16 MiB
  of file bytes before deduplication. The encoded objects together must
  also fit the 16 MiB preview store.
- Use a quiet source tree. A second bounded pass checks names, file
  identities and bytes. Any read error or detected change fails the
  entire import. This is not an atomic OS snapshot. The [import tests](../../src/import/tests.rs)
  compare the frozen batch with an in-memory tree.

## Account-only control

On Linux and macOS, [local control](../../src/control.rs) uses filesystem
Unix sockets, never TCP or the [HTTP peer protocol](../../../collective-http/README.md).
Other platforms have no control channel or network fallback.

- The [registry](../../src/session/registry.rs) locks one directory per
  effective user while choosing an owner. Bind a standalone role only on
  confirmed host absence. Connect to an existing host under the lock and
  keep that stream; never look up a replacement or replay a command.
- [Endpoints](../../src/control/endpoint.rs) require checked ancestors,
  private `0700` directories, `0600` sockets and matching user IDs on
  both ends. Use the same [lease guard](../../src/control/endpoint/lease.rs)
  for the account gate, occupancy probes and owners. It explicitly unlocks
  even on early returns so a forked child cannot prolong the lock. Owners
  verify and unlink their socket before releasing the lease. Binding
  requires an empty slot. Empty lock directories can remain; they contain
  no session records.
- `collective stop --recover-stale` is the only cleanup opt-in. Like plain
  `stop`, hold the account gate across host, reader, share and standalone
  storage slots, even after a failure. Stop leased owners normally.
  Never retry a failed live
  request as stale cleanup. For an unleased socket, keep the owner lease
  from inspection through a bounded `ConnectionRefused` and unlink.
  Recheck both locked directories and the same account-owned, single-link
  `0600` socket immediately before unlinking relative to the owner handle.
  Report `UNKNOWN` unless all slots are clear. No prompt, peer request,
  restart or transfer of consent.
- Choose one registry per effective account, independent of the working
  directory, `HOME`, `TMPDIR` and `XDG_RUNTIME_DIR`. Check the OS runtime
  directory itself for account ownership and `0700` before using its
  `collective` child. On Linux use `/run/user/<euid>/collective`. Only if
  `/run/user` or the account directory is absent under checked ancestors
  (for example, in a minimal container), use `/tmp/collective-<euid>`.
  On macOS query `/usr/bin/getconf DARWIN_USER_TEMP_DIR` with an empty
  environment and replace the leading `/var/` with `/private/var/` without
  following links. Any other lookup or trust failure means unknown, not
  permission to try another location.
- Only builds with debug assertions accept `COLLECTIVE_CONTROL_DIR`.
  The [real-process walkthrough](../../tests/walkthrough.rs) sets it separately
  for each installation's children, including `stop`. Pass the path through
  the same checks without resolving symlinks or falling back to the real
  account. Keep the test and binary guards in sync.
- Ordinary control requests require a complete frame and end of input.
  Staged requests keep the client connected during preparation. For a
  join, check the proposed root, alias and suggestion before sending
  `COMMIT`. A new `--as` binding must match the exact requested name.
  Require the same binding in the final reply. Allow 16
  simultaneous exchanges, with a two-second deadline and a 16 KiB control
  body limit. A successful listing uses a separate bounded reply for up
  to 256 names, each with an optional directory marker and a newline.
- [File exchanges](../../src/control/file.rs) keep the same request cap.
  Monitor disconnects during the longer, bounded multi-object read.
  Accept at most one draft file (256 MiB), a checked receipt and EOF.
  Never pass a partial control reply to stdout or retry it standalone.

## Protected storage

- [Options](../../src/session/storage/args.rs) validate sizes before
  discovery. [First-use review](../../src/session/storage/mod.rs) belongs
  to the caller. Discover without creating, keep the selected connection
  or recheck standalone ownership under the gate **after** consent.
  Never hold that gate across review, key service calls or storage I/O.
- [Storage control](../../src/control/storage.rs) keeps one private
  exchange across review and vault confirmations. Setup asks once;
  rotation, retirement and new publisher setup ask separately for each
  created or deleted key. Send only bounded operations, settings, location
  identities, reviews, confirmations and a closed result across the socket.
  Large registration requests and whole-folder reviews use 16 KiB
  frames. A yes must identify the complete review on this exchange.
  Reject lost replies without trying another owner. Map failures to
  [safe guidance](../../src/session/storage/failure.rs) before sending.
- The [owner](../../src/session/storage/owner.rs) moves the handle and
  gate into a blocking task. Disconnect or shutdown cancels work. Drain
  the task and drop key access before releasing the endpoint.
  [Disk access](../../src/session/storage/disk.rs) takes the stable lock
  before opening a provider. Recheck [Linux settings](../../src/session/storage/enrollment.rs)
  and the clean authenticated inventory on reuse. Do not bind the store
  to the preview engine.
- Bind rotation and retirement review to the same directory and retirement
  state under that lock. Create each change's vault callback for the
  current caller, even on a warm host. [Pending rotation](../../../collective-storage-fs/docs/internal/README.md#account-store)
  allows use but changes `rotate` into cleanup only. Finishing retirement
  releases only the store slot, not the host.
- [Tests](../../src/session/storage/tests.rs) use a scripted provider,
  protected memory, real directory locks and Unix sockets. Keep disposable
  disk tests in [parity](../../../collective-parity/docs/external/storage-parity.md).
  Signed and enrolled fresh-process checks remain a
  [separate gate](../../../../docs/adrs/0041-protected-storage-setup.md#verification-and-handoff).
- [Offline recovery](../../src/session/storage/offline.rs) never attaches.
  Capture the inherited pipe before `getconf` or runtime startup. Use the
  standalone slot, blocking owner and caller's terminal. Neither the pipe
  nor a recovery operation belongs in the serializable `Job`.
- [Reconciliation](../../src/session/storage/offline/audit.rs) reports
  individual bindings even when the full catalog refuses to open. Recheck
  the catalog and frozen public proofs before and after consent. Unknown
  tips, independent history pins without catalog proof, conflicts or
  gaps keep the authenticated write block. Never let an archive path
  select the original account or trigger a rebind.

## Publisher identity

Internal only. [ADR 0033](../../../../docs/adrs/0033-public-releases-and-local-history.md#who-can-sign-and-what-advances)
requires a separate decision before the first release. No preview command
invokes `publisher_identity`. Never infer authority from a name, link,
join, folder registration or saved commit.

- [Review](../../src/session/storage/publisher/review.rs) the account,
  registered folder, saved edition and relative selection (`.` for all),
  public audience, collection ID, policy and key fingerprints at the
  calling terminal. Compare the offline fingerprint independently.
  No provider selectors, raw keys or signing permits in replies.
- [Verify](../../src/session/storage/publisher/policy.rs) retained or
  explicitly supplied public v1 evidence offline. Check both branches
  from genesis, retain verified advances even on revocation and freeze on
  a verified dispute. Reopen the exact daily items in the same account.
- [Records](../../src/session/storage/publisher/records.rs) distinguish
  unbound credentials from the one-to-one mapping of folder key and
  subtree to collection. A later save changes the review, not that mapping.
  `review` returns in-process consent. Recheck with `prepare_install` under
  the owner gate. Stage the returned puts **only with the first release**
  through its single flush. The release coordinator must still resolve
  the named directory in the saved tree, review disclosure and obtain
  signing consent. Only the synthetic tests supply a release here.
- [Recovery](../../src/session/storage/publisher/recovery.rs) flushes the
  key lookup before insertion and records a pending successor only after
  the provider reopens the key. Confirm that successor before using the
  daily governor or installing an externally endorsed policy. To abandon
  an unendorsed proposal, verify the key or its absence and confirm discard
  separately. Keep all provider items, lookups, the binding and history.
  Stop on uncertain access or outcome. Signed macOS and enrolled Linux
  restart tests remain hardware gates.

## Session lifetime

The [session runner](../../src/session.rs) starts the foreground host
without transport backends or replication. Log only activity and counts
in the host terminal. On stop, cancel work and close the control socket
**before** replying. The client requires both acknowledgement and endpoint
release.

- The [reader slots](../../src/session/readers.rs) implement
  [ADR 0028](../../../../docs/adrs/0028-browsing-joined-collections.md) and
  [local naming](../../../../docs/adrs/0035-collection-cli.md#which-blog-did-i-open).
  Count reservations and closing readers toward eight. Serialize new
  joins through confirmation. An active root keeps its alias and route,
  even at capacity. Allow two reads total through delivery to the
  client, with a task group and peer route per binding. Never hold
  the slot table across an await. Keep this eight-join control intact
  when testing [ADR 0045's catalog](../../../../docs/adrs/0045-joined-snapshot-membership.md#how-to-decide).
  Only [measurement drivers](../../../collective-fs/docs/external/README.md#temporary-snapshot-membership)
  enable `membership-trial`. Never share reader bytes with the serving store.
- Keep `Join::requested` separate from the public link. Check explicit
  collisions against other active and closing readers before duplicate
  detection or dialing. Reserve the proposed name through verification
  and confirmation without blocking unrelated renames. `rename` changes
  only the binding's watched alias, never its route, cache slot or cancellation
  token. Reject a duplicate proposal if the binding left or changed names
  before confirmation.
- The [cache](../../src/session/cache.rs) manages one 16 MiB memory store.
  Disable automatic host cache writes. Stage a verified root outside
  the cache until commit. Plan least-recently-used evictions before
  deleting anything, skipping objects in an active walk. A read can
  bypass admission; a new root must fit. Count each resident CID once
  globally and once for each reader that used it.
- The [status reply](../../src/session/status.rs) reports counts, active
  aliases, roots and live cache usage separately from the shares. Never
  expose reader endpoints. Treat inconsistent details as unknown. Shell
  and prompt show the same account report, separate from working-folder
  review. Only `--verbose` prints slot and cache accounting to stderr.
  Bare shell `ls` and prompt `ls` at `/` use the active names in that
  byte-sorted reader snapshot, never a read slot or a peer request.
- `leave` shuts down the exact binding, waits for its read guards to
  drain and releases its cache claims before slot reuse. Only the last
  standalone leave ends the owner. Check endpoint release under the
  account lock in that case. One-shot reads and sharing stay independent.
- Report remaining roles from fresh local status, not the view before a
  leave or withdrawal. A remotely stopped owner must acknowledge shutdown
  without waiting for the account gate the caller holds. On a local
  prompt exit or interruption, close first, then check independent roles.

## Sharing and withdrawal

- [Parse](../../src/main.rs) `share` and `serve` as the same operation,
  likewise `unshare` and `unserve`. [Select](../../src/session/registry.rs)
  the foreground host or the first standalone share terminal under the
  account gate. Later callers attach there, never to a reader. The
  [catalog](../../src/session/share/catalog.rs) implements the
  [four-slot bounds](../../../../docs/adrs/0039-independent-snapshot-shares.md#limits-for-one-account).
  Reserve `--as` or the suggested public label and the one 128 MiB
  preparation budget before scanning. Reject collisions ignoring ASCII
  case. Look up the exact displayed spelling. Never hold the catalog
  lock across an await.
- Only the caller reads the directory and asks for consent. Show the
  root and unfiltered scope even without `--verbose`. The
  [private exchange](../../src/control/offer.rs) binds the owner instance
  and generation through review (five minutes), transfer (30 seconds),
  `COMMIT` and receipt. Rebuild from frozen names and bytes, never a path.
  [Verify](../../src/session/share/tree.rs) every child against the review.
  A failed link write does not undo consent at a separate owner.
- The [sharing report](../../src/session/status/shares.rs) checks the
  bounded, byte-sorted links and aggregate charges from the status frame.
  `shares` and `link` use this local snapshot without reopening the
  folder or asking peers. A same-named reader, even in another terminal, requires
  `link --share`. Only active offers disclose names and endpoints.
  Count pending and draining work separately.
- The [peer loop](../../src/session/share/peer.rs) accepts on a distinct
  numeric loopback listener per active grant only after confirmation. Each
  request checks the same generation and can only `GetObject` from its own
  sorted index. Pool identical bytes within 16 MiB, but charge each grant's
  index separately within 4 MiB. Never consult the reader cache.
- `unshare` refuses ambiguous owners and selects once. Bind the name
  and generation through `COMMIT` and the receipt. For a bare withdrawal
  require a sole entry at both selection and commit. Revocation closes
  admission and interrupts delivery, including writes on reused
  connections. The last worker releases the claims and name before
  acknowledgement, even if the waiting client disconnects. Only the final
  standalone retirement also closes the control endpoint before replying.
  A disconnected last reviewer can trigger the same shutdown without
  a reply. Reject incompatible IPC: an older standalone `unserve` sent
  a whole-owner stop. Keep `serve <directory>` and bare `unserve` for
  the [single-offer controls](../../../../docs/adrs/0039-independent-snapshot-shares.md#compatibility-and-verification)
  in #483 and #499. See the
  [catalog races](../../src/session/share/catalog/tests.rs) and
  [process tests](../../src/session/tests/serve.rs).

### Measure independent shares

Only the `share-trial` build accepts the [measurement driver's](../../../collective-sim-cli/docs/external/share-experiment.md)
private `--share-trial <absolute-control-directory>` prefix. Every
invocation, including `stop`, uses the normal account checks there,
without fallback or storage commands. Never install this build.

[Trial counters](../../src/session/trial.rs) sample at the owner's
status boundary, before formatting the reply. Only the owner's stderr
gets the sample. Keep counts off both protocols. Count the accept task's
polls, dials, accepts and actual stream bytes separately. Hold delivery
counts with the same response guard as the read permit. The [Mac probe](../../src/session/trial/macos.swift)
reads resident memory and live malloc blocks, not catalog charges.
The attached caller times its own reservation through link output.

## Joining and dispatch

- The [reader](../../src/session/reader.rs) checks the link again in the
  owner. Only reads get a direct, outbound-only loopback HTTP client,
  with one peer, no retries and a one-second deadline per request.
  Both `join` and `ls` fetch locally first by bare CID. Join checks only
  the [root directory](../../../collective-fs/src/draft/directory.rs) to
  suggest the first declared file. The [filesystem reader](../../../collective-fs/src/draft/reader.rs)
  checks the requested directories, not their children. Only a verified
  parent can establish an absent name.
- Commit the binding only after verification and, when attached, client
  confirmation. Check the receipt against the requested root and alias
  before printing it on stderr in the calling terminal. Use the host's
  share state from the receipt or the standalone reader's account check
  at reporting time. Distinguish a pending request from a confirmed share
  without copying the share's link, name or root into the join notice.
  Failed ownership checks mean unknown, not absent.
- The [standalone prompt](../../src/session/prompt.rs) owns all its
  joins. Reject a second shell `join`. Start at `[/] reader>` regardless
  of reader count. Inside a directory prefix every path once, before
  `Action::parse` checks the entire in-snapshot path. Never retry under
  another alias. Shell and IPC paths stay qualified. Only `cd /` resets
  locally; other `cd` commands require a verified listing, not just a
  directory entry. Don't print the listing or change the shell's location.
- `Readers::select` resolves the exact spelling once. For `cd`, watch
  that binding **before** awaiting verification. Keep only the watch and
  relative path, not a read guard. Redraw on a local or external rename
  without discarding input or following a reused spelling. Give
  cancellation priority over [queued input](../../src/session/prompt/input.rs)
  and wait for the drain outcome. On external leave, discard buffered
  lines and partial input for the old location before redrawing `/`.
  A reused alias can't inherit the location. Keep blocking input off
  the runtime so signals and control work at an idle prompt.
- Check the complete listing before printing names on stdout and the
  cache or loopback notice on stderr.
- [File reads](../../src/session/open.rs) use `collective-fs`'s path
  validation and `Reader::read_file` with `Host::fetch_object_bytes`.
  Joined reads reuse the reader cache. One-shot reads get a separate
  engine, never a slot or listener. Only the calling terminal receives
  the edition, network or cache notice and complete verified bytes.
- [Process fixtures](../../src/session/tests.rs) inject private control
  directories and test handlers for pending commands. The
  [join and listing](../../src/session/tests/join.rs) and
  [open](../../src/session/tests/open.rs) tests record real HTTP requests
  at an independent loopback publisher. The [multi-reader tests](../../src/session/tests/multi.rs)
  hold confirmations and peer replies to check slot reuse, prompt resets
  and cache pressure.

## Walkthrough evidence

The [offline counter](../../examples/count_walkthrough.rs) checks the
[versioned task and synthetic trace](../../../../scenarios/walkthrough/README.md).
The [schema](../../tests/walkthrough/task/schema.rs) separates planned steps
from observed actions. The [validator](../../tests/walkthrough/task/mod.rs)
builds the expected root from the same two files as the process test,
checks action order and receipts, then counts each role separately.
Run only the [offline cases](../../tests/walkthrough/task/tests.rs) with
`cargo test --locked -p collective-cli --test walkthrough task::`.

The [installed visit](../../../../scenarios/walkthrough/README.md#run-the-installed-preview)
passes real terminal observations to the same counter. Only the offline
example takes a trace file, and it accepts synthetic traces only.
The [recorder](../../tests/walkthrough/evidence.rs) observes installs,
transfers, process arguments and prompt input. Close the action window
at the task's endpoint. Later cleanup still has to pass. Keep terminal
text, local paths and addresses out of the collector's private handoff.
On assertion failure keep the attempted actions, not a shorter success.

To reproduce the short-output comparison, run the same preview task at
`0e98bd6b7b23` (measurement only, unchanged CLI) and `9ea1469` (shorter
notices). From each checkout:

```sh
cargo test --locked -p collective-cli --test walkthrough \
  visitor_opens_the_suggested_page_in_four_actions -- --exact --nocapture
```

The installed-binary test counts the same
**four visitor actions** in both runs: install, transfer one link, join,
open. With synthetic files provided, the publisher separately installs,
runs `serve` (the v1 spelling of `share`) and confirms. Help and status
come after the first verified page. Count stdout for reports, stderr for
notices and reader help, including the next prompt. Check the five file
bytes separately. The current validator and synthetic trace require
`[/] reader>` followed by one space at the root. The counts below
predate navigation.

| Default output on macOS | Before (lines / bytes) | After (lines / bytes) |
| --- | --- | --- |
| Join | 7 / 374 | 6 / 305 |
| Open | 3 / 201 | 3 / 201 |
| Reader help | 10 / 559 | 7 / 423 |
| Shell help | 50 / 2882 | 24 / 1466 |
| Status: reading | 7 / 479 | 6 / 421 |
| Status: sharing | 9 / 565 | 7 / 441 |
| Status: stopped | 7 / 331 | 2 / 140 |

These are isolated account directories, not a clean-machine qualification
or a human trial. The port length can affect the sharing byte count.
This does not compare single-reader and multi-reader behavior.

The [four-step visit](../../tests/walkthrough.rs) uses the installed
publisher's link unchanged. The one-shot, browsing and foreground-host
visits keep its root but route the reader through a
[loopback observer](../../tests/walkthrough/peer.rs).
It checks each `GetObject` and the end of each connection, forwards reads
without caching, and stays up after the publisher exits to catch unexpected
dials. A separate same-account test joins a different snapshot under the
same name and checks that only the confirmed share remains fetchable.
Other checks inject corrupt bytes, exceed the reader's cache
limit and ask for a cached object back over an outbound connection.

The [two-snapshot walkthrough](../../../../scenarios/walkthrough/README.md#compare-two-collections)
records separate host and prompt visits, with and without injected
failures. [Navigation checks](../../tests/walkthrough/navigation.rs)
match exact receipts to the task's four targets and drain each loopback
observer after each checked action. Count pasted links at both the shell
and prompt boundaries, replacing them with role labels in the report.
After leaving `town`, check the surviving reader's exact cache charge.
An independent client reads the confirmed `notices` share, but its
listener returns empty `404` replies for reader-only objects. Run
`cargo test --locked -p collective-cli --test walkthrough two_collections`.

### Two readers and two offers

Run `cargo test --locked -p collective-cli --test walkthrough shares::`
for the [installed two-offer checks](../../tests/walkthrough/shares.rs)
in both ownership modes. Keep the one-share control above and the
[installed visit](../../../../scenarios/walkthrough/README.md#run-the-installed-preview)
unchanged. The [manual sequence and costs](../external/independent-shares.md)
are for [#483](https://github.com/timfpark/collective/issues/483) and
[#488](https://github.com/timfpark/collective/issues/488), not results
for the [uncoached trial](https://github.com/timfpark/collective/issues/520).

The visitor opens the exact printed links. The [peer fixture](../../tests/walkthrough/peer.rs)
also requests known objects outside each grant. To check cancellation,
the album index uses two large binary parts of different lengths. Stop
reading both replies and require overload on a third valid request while
the blog still responds. After withdrawal the owner must have closed the
old sockets. Already queued bytes may arrive, but draining them must not
complete either blocked reply. Test the old connection again after name
reuse, not just the old port: a new grant can reuse a port.

Inspect live sockets using `/proc` on Linux or `/usr/sbin/lsof` on macOS,
with the confirmed share as a positive control. Check child process groups,
private socket removal and lock release before deleting the executable.
Only empty lock directories and the unchanged source tree may remain in
the isolated homes. Check this before the test fixture removes them.
