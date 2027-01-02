---
title: User walkthrough and Day-1 / Day-2 workflows
description: Commands, shareable artifacts, file-access tiers, and Stage 4 walkthrough contracts from install to verified reading, donating space, offline edits, and access revocation.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - ux
  - cli
  - walkthrough
  - onboarding
  - workflows
  - usability
estimated_reading_time: 22
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Status: Accepted; amended 2026-12-23 by
[ADR 0012](./0012-threat-model-and-privacy-goals.md) and 2026-12-24 by
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md);
amended 2026-12-26 by [ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amended 2026-12-27 by [ADR 0023](./0023-working-folders-and-local-editions.md);
amended 2026-12-30 by [ADR 0035](./0035-collection-cli.md);
amended 2026-12-31 by [ADR 0042](./0042-read-only-snapshot-mounts.md)

Design Collective's user experience around **one `collective` binary**,
**four everyday concepts** (collections, space budgets & pins, local drafts &
editions, and access invites), and **safe-by-default single-artifact
onboarding**, hiding internal storage plumbing such as shard boundaries,
prefix-tree identifiers, placement records, and daemon ports:

1. **Zero-plumbing Day-1 onboarding via single shareable artifacts.**
   - Users install **one** `collective` executable
     ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
     [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) that handles
     CLI commands, a transparently managed local host service over a
     user-private local inter-process communication (IPC) socket, built-in Tor
     support in release builds, and a built-in localhost read fallback — never
     separate CLI, daemon, database, and mount binaries.
   - Replace multi-string peer/collection/key plumbing with three distinct
     shareable artifacts:
     - **Public collection link** (`collective://public/...`): bundles the
       root content identifier (CID), optional human label, and optional
       bootstrap peer hints into **one** non-secret shareable link (URI) safe
       to post anywhere.
     - **Private envelope link** (`collective://envelope/...`) paired with a
       reader's public **Reader Card** (`collective-id:...`): references an
       [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
       access envelope (`E1`, `E2`) whose slots are encrypted to each member's
       public key — keeping **zero decryption secrets** in copy-pasteable links
       so an accidental paste grants no read access. Because link metadata
       (envelope CID, optional label, transport flag, and bootstrap peer hints)
       remains visible, share private envelope links over a private channel
       whenever collection existence, endpoints, or member associations are
       sensitive.
     - **Scoped bearer grant file** (`*.collective-grant`, mode `0600`,
       passphrase-protected by default): for one-off subtree delegation
       (`B1` without `A`) or pre-install onboarding when a recipient has no
       keypair yet. Never print raw unmarked `<cid>:<key>` URLs to stdout or
       accept raw secrets in command-line arguments.
   - Under [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s strict
     `install_to_first_page_steps` rubric, a newcomer reaches a verified page
     in **4 steps** via CLI (**5 steps** via OS mount) for a public collection,
     and **6 steps** for a zero-secret private collection (or **5 steps** with a
     passphrase-protected grant file), down from 11–12+ error-prone manual
     steps.
2. **Explicit consent for storage donation and unmistakable transport privacy
   mode.**
   - First-run auto-initialization creates a local device identity and starts
     the local host safely in **reader mode** (`0 B` donated preservation
     capacity, plus a small evictable local verification cache). Contributing
     disk space (for example, `500 GB`) always requires an explicit user
     command (`collective storage set --limit 500GB`), honoring
     [ADR 0001](./0001-decentralized-local-first-storage.md).
   - Every network-facing command displays an unmistakable transport badge
     (`Network: Direct (IP visible to peers)` versus
     `Network: Tor-only (Arti; direct IP disabled)`). Passing `--tor-only`,
     setting global Tor-only mode, or joining an invite marked `net=tor`
     structurally disables direct TCP dialing
     ([ADR 0006](./0006-transport-independent-service-interfaces.md)) —
     Collective never silently falls back from Tor to clearnet.
3. **Honest Day-2 workflows honoring local-first and cryptographic
   boundaries.**
   - **Donating space & pinning:** Users set a total storage limit and pin
     human paths (`county-archive/town-history`), while the host manages
     automatic **blind sharding** (preserving slices of other branches' data
     using only visible links without read keys, per
     [ADR 0003](./0003-storage-objects-and-application-entities.md)) without
     exposing shard or prefix-tree CIDs. Pinned items are protected from
     eviction.
   - **Offline edits & publishing:** Editing through a mounted folder or a
     subtree `checkout` modifies only a local working draft. `collective
     commit` works 100% offline and explicitly reports `SAVED LOCALLY ONLY —
     0 other branches confirmed`; `collective publish` reports external
     durability only after other branches return durable-flush confirmations,
     scoping confirmation to the newly written correction objects unless every
     reachable object of the edition is verified and flushed
     ([ADR 0001](./0001-decentralized-local-first-storage.md),
     [ADR 0003](./0003-storage-objects-and-application-entities.md)).
   - **Delegation & forward revocation:** Scoped delegation (`B1` without `A`)
     and offline member revocation (`E1 -> E2`) follow
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
     disclosing openly that lazy forward revocation leaves unchanged objects
     readable to anyone retaining prior keys while their ciphertext remains
     available (unless optional eager re-encryption and old-edition retirement
     are used), and warning before removing the last steward or recovery
     backup.
   - **Citation verification & error clarity:** `collective verify` checks
     cited editions offline or online and preserves every distinction across
     [ADRs 0001](./0001-decentralized-local-first-storage.md),
     [0003](./0003-storage-objects-and-application-entities.md),
     [0006](./0006-transport-independent-service-interfaces.md),
     [0009](./0009-self-describing-cids-and-composable-codecs.md), and
     [0010](./0010-read-access-control-key-distribution-and-revocation.md):
     verified bytes, `UnavailableLocally`, unreachable peers, discarded corrupt
     peer bytes, unsupported formats, missing permission, blocked
     confidentiality downgrades, and writer link mismatches.
4. **Three-tier cross-platform file access from one binary.**
   - Present collections across Linux, macOS, and Windows through:
     (1) **CLI and subtree `checkout`** (always available, zero drivers),
     (2) **native OS filesystem mounts** (`collective mount`, backed by
     `collective-mount` using user-space filesystem drivers: Linux FUSE,
     macOS FSKit, and Windows WinFsp or ProjFS), and (3) a **built-in
     loopback-only read/browse fallback** (`collective browse`, binding
     `127.0.0.1` / `[::1]` so it is reachable only from the local machine on
     an OS-assigned ephemeral port with a per-session random token, serving
     web browsing and optional read-only WebDAV — a file-sharing protocol built
     into Finder, Explorer, and Linux file managers — when OS mount drivers are
     unavailable).
5. **Versioned Stage 4 walkthrough manifests paired with human usability
   trials.**
   - Commit canonical JSON walkthrough manifests under `scenarios/walkthrough/`
     that drive automated clean-machine CI verification of Day-1 and Day-2
     workflows, mechanically enforce
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s step-count rubric
     and secret-hygiene checks, and pair with milestone human usability trials
     recorded in `scorecard/records/` without ever substituting scripted CI
     speed for human completion time.

**Scope and exceptions.** This record governs the user-visible mental model,
command surface, shareable artifact contract, safety/privacy presentation,
cross-platform file-access tiers, and Stage 4 walkthrough verification contract
across Collective's storage, filesystem, versioning, and networking subsystems.
No CLI, host, or mount implementation exists yet; this record establishes the
UX contract before commands harden around internal plumbing. Exact URI grammar
and byte encodings under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), internal
shard-partitioning and placement algorithms, mutable collection naming and
signed heads, OS-specific FUSE/FSKit/WinFsp driver internals, and formal
threat-model proofs are separate decisions.

*ADR 0019 supersedes the managed host default, automatic donation of spare
capacity and examples mixing verification messages with file output.
Commands attach to an explicitly started foreground `collective host` or
run standalone without starting a service. Keep consent separate and
diagnostics on stderr. The ADR 0012 and ADR 0013 amendments remain in force.*

*ADR 0023 replaces the everyday Day-2 `checkout`, `status <alias>` and
`commit <alias> --from` examples with commands run inside a working folder.
The folder is the draft. Saving locally and publishing remain separate.*

*ADR 0035 replaces the public `publish <alias>` walkthrough and its
output. Review a saved edition against the last public release. Report
signing, announcement, sharing and confirmed copies separately.*

*ADR 0042 replaces the mounted walkthrough and its step count for read-only
mounts. Attach selected readers explicitly to one read-only view with
bounded on-demand fetching on cache misses, verified-on-ingress OS
caching, bounded read-ahead, read-only `mmap`, explicit FUSE
invalidation and an `--offline` opt-in. No mount on join, writable
overlay or automatic browser fallback. Count setup and confirmation. The
`#519` / `#527` first trial evaluates Linux FUSE first using synthetic
in-memory fixtures before shipping.*

## Problem and constraints

In the
[library example](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline),
ordinary branch librarians, volunteers, and researchers must accomplish
four everyday jobs on modest Linux, macOS, and Windows machines:

1. Install Collective on a clean computer and verify page 7 of the town history
   without downloading a 50 TB collection.
2. Dedicate 500 GB of disk space, keep the local town history pinned for
   offline reading, and donate spare space to preserve other branches' books.
3. Correct a typo (`"1890"` to `"1891"`) offline using familiar editors and
   share the corrected edition once back online.
4. Share a private book with a visiting researcher without exposing restricted
   holdings, remove a departed volunteer before publishing the next edition,
   and verify a cited edition years later while offline.

Prior decentralized storage prototypes often fail ordinary users long before
network protocols are stressed, because internal architecture leaks straight
into the command line:

- **Multi-component installation friction:** Requiring separate CLI, daemon,
  external database (such as PostgreSQL), and filesystem-mount binaries forces
  every branch to perform systems administration just to read one file.
- **Exposed DAG and replication plumbing:** Forcing volunteers to create shards
  manually and paste raw internal identifiers (such as separate prefix-tree and
  shard `<cid>:<base64key>` strings) into placement commands breaks whenever
  internal sharding algorithms evolve and guarantees copy-paste mistakes.
- **Multi-string onboarding and secret leakage:** Requiring a newcomer to copy
  three separate opaque strings out of band — a 64-character node identifier, a
  `.onion` address, and a raw `<cid>:<base64key>` root descriptor — inflates
  step counts and trains users to paste decryption keys into chat apps, emails,
  and shell histories.
- **Fragile local-port servers:** Running manual local HTTP servers on
  hardcoded ports (such as `localhost:8000`) causes port collisions, breaks
  multi-user machines, and exposes unauthenticated local endpoints to browser
  tabs.

Meanwhile, minimizing commands recklessly creates its own hazards:

- Silently donating a newcomer's disk space violates
  [ADR 0001](./0001-decentralized-local-first-storage.md)'s user-controlled
  storage budget.
- Silently falling back from Tor to direct IP connections destroys privacy for
  sensitive branches
  ([ADR 0006](./0006-transport-independent-service-interfaces.md)).
- Hiding the difference between "saved locally" and "confirmed on another
  branch" — or between "unavailable locally" and "missing from the collection"
  — misleads users into losing data or distrusting valid archives
  ([ADR 0001](./0001-decentralized-local-first-storage.md),
  [ADR 0003](./0003-storage-objects-and-application-entities.md),
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

Collective must therefore design the user-facing walkthrough *before* CLI
commands, membership tools, and mount adapters solidify around internal
plumbing.

## Shareable artifacts and safety boundaries

Collective replaces ad-hoc raw strings with **three distinct shareable
artifacts** tailored to public collections, recipient-bound private access, and
one-off bearer delegations. Every artifact bundles bootstrap peer hints
(logical `PeerId` plus opaque endpoint descriptors per
[ADR 0006](./0006-transport-independent-service-interfaces.md)) together with
its target CID so newcomers never enter separate peer and collection strings.
Peer hints are purely advisory for discovery — every fetched byte is still
hash-verified against its trusted CID before parsing
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).

| Artifact | Surface form | Secret material inside? | Exposure if pasted publicly? | Primary use |
| --- | --- | --- | --- | --- |
| **Public collection link** | `collective://public/<R1>?name=...&peer=...` | **None** | **None** (intended for public sharing) | Public-domain libraries, research citations, library websites |
| **Private envelope link** (+ **Reader Card**) | `collective://envelope/<E1>?name=...&peer=...&net=tor` (and `collective-id:pub:...`) | **None** (slots encrypted to each reader's public key per [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) | **No decryption access, but exposes link metadata** (envelope CID, optional label, transport flag, peer hints, and channel context; share privately when sensitive) | Ongoing private branch membership, automatic `E1 -> E2` updates, forward revocation |
| **Scoped bearer grant file** | `*.collective-grant` (file mode `0600`, passphrase-protected by default) | **Yes** (wraps `ObjectRef::Keyed(B1, K_B1)`) | **Requires both file and separate passphrase** (treat file as sensitive; never post both) | One-off subtree delegation (`B1` without `A`) or onboarding a recipient who has not installed Collective yet |

### Preventing accidental capability, metadata, and clearnet leaks

Five mechanical and operational rules guard every shareable artifact and
command:

1. **No raw `<cid>:<key>` URLs or CLI-argument secrets:** Collective never
   prints an unmarked bearer capability URL by default and never accepts a raw
   decryption key or passphrase as a positional command-line argument (which
   leaks into shell history and process lists). Bearer delegations write a
   `0600` passphrase-encrypted `.collective-grant` file and prompt on an
   interactive terminal (or read from a dedicated file descriptor/stdin in
   automation). An explicit escape hatch for already-encrypted pipelines
   (`--raw-file`, still writing a `0600` file, never stdout) requires explicit
   opt-in and prints a warning.
2. **Distinguish absence of secrets from metadata confidentiality:** Although a
   private envelope link (`collective://envelope/<E1>...`) carries zero
   decryption keys and `E1`'s slots are recipient-anonymous
   ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   the link still exposes visible metadata: the envelope CID (`E1`), optional
   `?name=` label, `net=tor` flag, and bootstrap peer hints. Sharing it in an
   identifiable or public channel — especially alongside a reader's public
   Reader Card — can also reveal collection existence, participating endpoints,
   or reader-to-collection associations. Share private envelope links over a
   private channel whenever that metadata is sensitive; stewards can omit
   `?name=` and use `.onion`-only peer hints to minimize link metadata.
3. **Untrusted display labels:** The `?name=` query hint in a link suggests a
   friendly local alias (`county-archive`), sanitized to safe path characters
   and disambiguated on collision (`county-archive-2`). Security decisions and
   verification always bind to cryptographic CIDs, never display names.
4. **Reader-mode default (`0 B` donated):** First-run initialization never
   commits disk space to preserving other branches' shards. A newly installed
   machine starts with `0 B` donated preservation capacity and a bounded local
   verification cache (default `1 GB`, evictable anytime) until the user
   explicitly sets a storage budget.
5. **No silent downgrade from Tor to direct IP:**
   - Default mode for public links is `direct` (for low latency on ordinary
     public library networks), always displaying
     `Network: Direct (IP visible to peers; pass --tor-only for Tor)`.
   - **Host-wide Tor-only mode:** Passing `--tor-only` on first-run `join` or
     running `collective network mode tor-only` omits the direct TCP dialer
     from the host entirely
     ([ADR 0006](./0006-transport-independent-service-interfaces.md)), making
     accidental clearnet dials structurally impossible across all collections.
   - **Per-collection Tor-only lock:** On a dual-transport host already using
     `direct` for public libraries, joining a link or envelope declaring
     `net=tor` (or carrying only `.onion` peer hints) locks that collection
     exclusively to the Tor dialer and prints a notice reminding the user that
     other collections still use `Direct` unless they switch host-wide to
     `tor-only`.
   - If a Tor-only host or Tor-locked collection encounters a link containing
     only clearnet peers, it fails cleanly (`Cannot contact direct-only peers
     in Tor-only mode; no direct connection was attempted`) rather than
     silently leaking the user's IP address.

*(Packaging alignment with
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md): In developer
checkouts, `collective-tor` and `collective-mount` stay `runtime = "isolated"`
outside `workspace.default-members` to keep everyday Rust compilation fast.
Official end-user release builds of `collective-cli` enable `--features tor`
and platform mount adapters so librarians still install one self-contained
`collective` executable.)*

## Day-1 walkthrough: clean machine to verified page 7

All walkthroughs below reuse the
[town history](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions)
collection (`R1 -> [B1, A]`, `B1 -> [P1 ("1890"), Q]`). Every step is counted
strictly under
[ADR 0008](./0008-scorecard-for-evaluating-changes.md#8-ease-of-use)'s
`install_to_first_page_steps` rubric, where each install, CLI command, config
edit, out-of-band string or file transfer, setup/mount step, and file open
counts as `1` step.

### Day-1 Flow A: Public library collection (4 steps CLI / 5 steps mounted)

A newcomer at a branch receives one public link to the county archive cited at
edition `R1`.

| Step | Rubric category | User action | Exact command or artifact | Automatic handling (zero extra steps) |
| --- | --- | --- | --- | --- |
| **1** | Install | Install single `collective` binary | Package manager or installer (e.g., `brew install collective`, `apt install collective`, `winget install Collective.Collective`) | Installs one `collective` binary; zero separate daemon, database, or mount binaries |
| **2** | Out-of-band transfer | Copy the single public link | `collective://public/<R1>?name=county-archive&peer=<hint>` | Bundles root CID `R1`, label, and bootstrap peer hint(s) into **1** non-secret artifact |
| **3** | Distinct CLI command | Join the collection | `collective join 'collective://public/<R1>?name=county-archive&peer=<hint>'` *(optional `--tor-only` stays 1 step)* | Auto-creates local state dir (`0700`) and device keypair, starts managed local host over private IPC socket, sets safe `0 B` donated budget (`1 GB` cache), verifies `R1` |
| **4** | Open & verify target page | Open verified page 7 via CLI | `collective open county-archive/town-history/page-07.txt` | Lazily fetches only `B1` and `P1` (skipping 50 TB archive and atlas `A`), CID-verifies raw bytes before parsing, prints verified content `"1890"` |

*Mounted-application variant (**5 steps**):* In Flow A above, running
`collective open` performs the open-and-verify step in one action (**4 steps**
total). To browse with desktop apps instead, replace Step 4 with Step 4
`collective mount county-archive ~/Libraries/county-archive` (or `collective
browse county-archive` when no OS mount driver is installed) plus Step 5
opening `town-history/page-07.txt` in any local app or browser. Passing
`--mount ~/Libraries/county-archive` directly on `collective join` collapses
the mounted path back to **4 steps** when an OS mount driver is present.

Expected CLI output for Steps 3 and 4:

```text
$ collective join 'collective://public/<R1>?name=county-archive&peer=<hint>'
Initialized local host (reader mode: 0 B donated; 1 GB evictable read cache)
Network: Direct (IP visible to peers; pass --tor-only for anonymous routing)
Joined collection "county-archive" at verified edition R1 (cid:...)
  Access:  Public (no keys required)
  Storage: On-demand (0 B pinned locally; atlas and unvisited books not fetched)
  Next:    collective open county-archive/town-history/page-07.txt
           collective mount county-archive ~/Libraries/county-archive

$ collective open county-archive/town-history/page-07.txt
1890
---
VERIFIED against edition R1 (path: R1 -> B1 -> P1; 2 objects fetched, 1 cached)
Network: Direct (IP visible to peers)
```

### Day-1 Flow B: Private invited collection (6 or 5 steps)

Private onboarding supports two paths depending on whether the newcomer shares
their public Reader Card first (recommended for ongoing branch staff) or
receives a pre-issued scoped grant file (for one-off visiting researchers).

#### Path B1: Recipient-bound access envelope (6 steps; zero leakable secrets)

1. **Install `collective`** (1 step).
2. **Display public Reader Card:** Run `collective id` (1 step). Auto-creates
   local device keypair and prints `collective-id:pub:...` (strictly public key
   material, safe to share in email or staff directories; share via a private
   channel when membership in a specific collection is sensitive).
3. **Share Reader Card** out of band with a collection steward (1 step).
   *(Steward runs `collective access grant restricted-archive --reader <card>`,
   writing `E1'` linking `R1` without changing `R1`'s CID per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md).)*
4. **Receive single envelope link:**
   `collective://envelope/<E1'>?name=restricted-archive&peer=<hint>&net=tor`
   (1 step; contains **zero decryption secrets** so an accidental paste grants
   no read access, though it still exposes the envelope CID, optional label,
   transport flag, and peer hints — share over a private channel when that
   metadata is sensitive).
5. **Join collection:** Run `collective join 'collective://envelope/<E1'>...'`
   (1 step). Automatically locks to **Tor-only** per `net=tor` (no clearnet
   sockets), fetches and verifies `E1'`, unwraps `(R1, K_R1)` locally using the
   device private key, and verifies `R1`.
6. **Open and verify page 7:** Run
   `collective open restricted-archive/town-history/page-07.txt` (1 step).
   Verifies `R1 -> B1 -> P1`, decrypts via `ObjectRef::Keyed`
   ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
   and displays verified `"1890"`.

#### Path B2: Pre-issued passphrase-protected grant file (5 steps; one-off visitor)

1. **Install `collective`** (1 step).
2. **Transfer `.collective-grant` file** out of band (1 step).
3. **Transfer passphrase** over a separate channel (1 step).
4. **Import grant:** Run `collective join ./town-history-b1.collective-grant`
   (1 step; prompts interactively for passphrase, never via CLI argv; enforces
   any declared `net=tor` policy and prints scope `town-history/ only`).
5. **Open and verify page 7:** Run
   `collective open town-history-b1/page-07.txt` (1 step).

*(An unencrypted `--raw-file` grant transferred over an existing end-to-end
encrypted messenger drops Step 3 to **4 steps**, at the explicitly disclosed
cost of bearer-file sensitivity and no automatic `E2` update enrollment until
the reader shares their public Reader Card.)*

### Step-count comparison against the manual multi-string alternative

Evaluating a manual multi-component architecture (separate CLI, daemon,
database, and mount binary plus separate peer, endpoint, and key strings) under
the exact same [ADR 0008](./0008-scorecard-for-evaluating-changes.md) rubric:

| Onboarding phase | Manual multi-string alternative | Collective public Day-1 (CLI / mount) | Collective private Day-1 (envelope / grant file) |
| --- | --- | --- | --- |
| **Install & service setup** | 4 steps (CLI, daemon, DB service, manual daemon start/config) | **1 step** (single `collective` binary; auto-start host) | **1 step** (single `collective` binary; auto-start host) |
| **Identity & out-of-band transfers** | 3 steps (64-hex node ID, `.onion` URL, raw `<cid>:<key>` string) | **1 step** (1 non-secret `collective://public/...` link) | **3 steps** (`collective id` + Reader Card + non-secret envelope link) / **2 steps** (grant file + passphrase) |
| **Peer & collection wiring** | 2 steps (`peer add` + `collection add`) | **1 step** (`collective join <link>`) | **1 step** (`collective join <link-or-file>`) |
| **Mount & open verified page** | 2–3 steps (separate mount binary with `--endpoint` + open file) | **1 step** (`collective open`) / **2 steps** (`mount` + open) | **1 step** (`collective open`) |
| **Total `install_to_first_page_steps`** | **11–12+ steps** | **4 steps** (CLI) / **5 steps** (mounted) | **6 steps** (zero-secret) / **5 steps** (grant file) |
| **Secret exposed in shell/chat?** | High risk (raw `<cid>:<key>` copied manually) | None (public) | **None** (envelope) / **Passphrase-gated file** (grant) |

## Day-2 workflows

All four Day-2 workflows align with
[ADR 0008](./0008-scorecard-for-evaluating-changes.md#8-ease-of-use)'s Stage 4
required walkthrough tasks.

### Workflow (a): Donating space and pinning locally within a storage budget

A small branch library wants to contribute **500 GB** to the 50 TB archive,
keep the local town history guaranteed offline, and let spare capacity preserve
other branches' books — without ever touching shard CIDs or prefix-tree CIDs.

```sh
collective storage set --limit 500GB
collective pin add county-archive/town-history
collective storage status
```

Expected output and invariants:

```text
$ collective storage set --limit 500GB
Storage budget updated: 500.0 GB total limit
  Pinned by you (protected from eviction): 0 B
  Community preservation (automatic):      up to 500.0 GB
  Privacy note: Preserving other branches' shards requires no read keys.

$ collective pin add county-archive/town-history
Pin recorded for county-archive/town-history (edition R1)
  Fetching path R1 -> B1 and pages...
  Status: PINNED LOCALLY (142.0 MB verified and flushed; 100% available offline)
  Excluded: Unpinned titles (including atlas/) remain on-demand.

$ collective storage status
Storage limit: 500.0 GB (used: 312.4 GB / 62.5%; hard cap enforced)
  Pinned local items (never evicted):    0.14 GB  (1 pin complete offline)
  Community preservation (automatic):  311.80 GB  (blind shards; no keys held)
  Read verification cache (evictable):   0.46 GB
  Headroom available for edits & pins: 187.60 GB
```

- **Honest pin state while offline:** If the librarian pins an unretained title
  while offline (such as `county-archive/atlas`), Collective records the intent
  and reports `Pin recorded — 0% available locally (UnavailableLocally); will
  fetch once connected` — never claiming the book has arrived
  ([ADR 0001](./0001-decentralized-local-first-storage.md)).
- **Hard budget protection:** Community preservation yields automatically to
  user pins and local edits and never exceeds the configured `500 GB` ceiling
  or evicts pinned data ([ADR 0001](./0001-decentralized-local-first-storage.md),
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)).
- **No exposed shard plumbing:** Internally, `pin add` resolves human paths to
  bare CIDs (`R1`, `B1`, `P1`, `Q`) and hands them to `LocalStore` while blind
  sharding fills donated space using only visible links
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)). Operators
  needing low-level diagnostics can inspect shard stats under an explicit
  diagnostic subcommand, never in routine workflows.

### Workflow (b): Staging and publishing a single-page correction (offline to online)

While the branch's internet connection is down, a volunteer corrects page 7 of
the town history (`"1890"` to `"1891"`) using any normal editor, commits
locally, and publishes once connectivity returns.

```sh
# Offline: edit either inside a mounted folder (--writable) OR a subtree checkout
collective checkout county-archive/town-history ./work-town-history
# Volunteer edits ./work-town-history/page-07.txt ("1890" -> "1891") with any app
collective status county-archive
collective commit county-archive --from ./work-town-history \
  -m "Correct town founding year on page 7 to 1891"

# Later, once back online:
collective publish county-archive
```

*(When editing inside `collective mount county-archive ~/Libraries/county-archive
--writable`, writes go straight into a local draft overlay that leaves `R1`
untouched, so `collective commit county-archive -m "..."` omits `--from`.
Checking out `town-history/` offline requires only the edited subtree's local
objects — already retained from Workflow (a)'s pin — and never fetches `atlas/`
or unvisited pages.)*

Expected output distinguishing local saves from remote copies
([ADR 0001](./0001-decentralized-local-first-storage.md)):

```text
$ collective commit county-archive --from ./work-town-history \
    -m "Correct town founding year on page 7 to 1891"
Committed local edition R2 (cid:...) from parent R1 (cid:...)
  Changed:    town-history/page-07.txt
  Objects:    3 new objects written locally (P2, B2, R2); page 8 (Q) and
              atlas (A) reused without fetching
  Durability: SAVED LOCALLY ONLY — 0 other branches confirmed
  Next:       Run `collective publish county-archive` once online to share R2.

$ collective publish county-archive
Publishing edition R2 (cid:...) for county-archive
Network: Direct (IP visible to peers)
  Transferred: 3 objects (4.2 KB)
  Durability:  CORRECTION CONFIRMED ON 2 OTHER BRANCHES
               (P2, B2, R2 flushed on all 3; complete edition not verified)
  Link:        collective://public/<R2>?name=county-archive&peer=<hint>
```

Per [ADR 0003](./0003-storage-objects-and-application-entities.md), a complete
copy of an edition requires every object reachable from `R2` — including
unchanged `atlas/` (`A`) — to be verified and flushed. Because this branch
never fetched `A` and peers acknowledged only `P2`, `B2`, and `R2`,
`collective publish` scopes its durability confirmation to the newly written
correction objects and reserves whole-edition copy counts for branches that
have confirmed the entire reachable graph.

If `collective publish` runs while still offline — or if reachable peers fail
to acknowledge a durable flush — it exits non-zero and prints
`Durability: SAVED LOCALLY ONLY — 0 other branches confirmed (offline / no
durable acknowledgments received). Edition R2 remains safely saved locally.`
Original citation `R1` remains intact locally alongside `R2`.

### Workflow (c): Delegating book `B1` and revoking volunteer `V` (`E1 -> E2`)

On a private collection (`restricted-archive`, encrypted under
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)), a
steward performs two everyday access changes:

#### 1. Delegating town history `B1` without exposing restricted atlas `A`

```sh
# Preferred when visiting researcher U has shared a public Reader Card:
collective access delegate restricted-archive/town-history \
  --edition R1 --to <researcher-reader-card>

# Alternative when U has not installed Collective yet:
collective access delegate restricted-archive/town-history \
  --edition R1 --grant-file ./town-history-b1.collective-grant
```

- The `--to` flow publishes scoped envelope `E_B1` (visible `links = [B1]`,
  one anonymous slot wrapping `(B1, K_B1)` to `PK_U`) and outputs a keyless
  `collective://envelope/<E_B1>?...` link (share over a private channel if
  collection or peer metadata is sensitive).
- The `--grant-file` flow prompts for a passphrase (never via CLI args), writes
  a `0600` encrypted file wrapping `ObjectRef::Keyed(B1, K_B1)`, and prints
  zero key bytes to the terminal.
- In both cases, `B1`'s non-required mention of `atlas/` carries only bare
  `Cid(A)` ([ADR 0003](./0003-storage-objects-and-application-entities.md),
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md));
  if `U` tries to open `atlas/`, Collective reports `PERMISSION REQUIRED`.

#### 2. Revoking departed volunteer `V` before publishing `R2` and `E2`

```sh
# Works completely offline using the encrypted editor roster in E1:
collective access list restricted-archive
collective access revoke restricted-archive --member volunteer-v

# Stage page 7 edit ("1890" -> "1891") and commit R2 + E2 offline:
collective commit restricted-archive -m "Correct page 7; revoke volunteer-v"

# Share R2 + E2 once online:
collective publish restricted-archive
```

Expected output and honest revocation disclosures:

```text
$ collective access revoke restricted-archive --member volunteer-v
Staged revocation: volunteer-v (pk:...)
  Forward revocation (default lazy mode):
    - Excluded from next access envelope (E2); cannot decrypt P2, B2, R2, or
      any newly added files even if volunteer-v hosts their raw bytes.
    - Copies and keys already obtained by volunteer-v cannot be erased.
    - Unchanged files (page 8, atlas/) retain their old keys (preserving R1
      citations and avoiding re-encrypting gigabytes). A volunteer who kept
      the R1 capability can still fetch and read them while their ciphertext
      remains available, even if not previously downloaded.
    - To cut off future reads of an unchanged sensitive folder under fresh
      keys (requiring cooperating branches to retire R1 and old ciphertext),
      run:
        collective access re-encrypt restricted-archive/atlas
  Next: commit and publish to emit E2.
```

- **Offline roster resolution:** `access list` and `access revoke` resolve
  member labels such as `volunteer-v` to their public keys (`PK_V`) using
  `E1`'s encrypted editor roster locally, never exposing names or static public
  keys to storage hosts
  ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
- **Remaining authorized branches** (`Branch 2`) fetch `E2`, `R2`, `B2`, and
  `P2` once online and unwrap `(R2, K_R2)` automatically using their existing
  device private key — zero out-of-band re-keying needed.
- **Key-loss guardrail ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):**
  When creating a private collection (`collective create --private`) or
  revoking a member that would leave fewer than two stewards, Collective warns
  clearly and prompts the steward to enroll a backup steward or generate an
  offline break-glass recovery kit (`collective recovery export`).

### Workflow (d): Verifying cited edition `R1` offline and reporting clear failures

Years after the original publisher has gone, a researcher verifies page 7 of
cited edition `R1` completely offline:

```sh
collective verify --offline county-archive/town-history/page-07.txt \
  --edition <R1>
```

Expected success output:

```text
VERIFIED (offline; 0 peer requests)
  Citation root: R1 (cid:...)
  Verified path: R1 -> B1 (town-history/) -> P1 (page-07.txt)
  Integrity:     All 3 objects match their cryptographic CIDs
  Links check:   Visible links match entity references on every object in path
  Access:        Public (encryption = none)
  Freshness:     Immutable historical citation — proves exact bytes of R1,
                 not whether a newer edition exists.
```

#### User-facing failure and status matrix

Every CLI command, mount diagnostic, and localhost browse page must preserve
the exact failure boundaries from
[ADRs 0001](./0001-decentralized-local-first-storage.md),
[0003](./0003-storage-objects-and-application-entities.md),
[0006](./0006-transport-independent-service-interfaces.md),
[0009](./0009-self-describing-cids-and-composable-codecs.md), and
[0010](./0010-read-access-control-key-distribution-and-revocation.md) rather
than collapsing them into generic "Not found" or "Corrupt" errors:

| Underlying condition | User-facing status | Plain-language message shown to user | Forbidden phrasing or behavior |
| --- | --- | --- | --- |
| All path objects verified & decoded | `VERIFIED` | Exact path `R1 -> B1 -> P1`, offline vs. peer source, public vs. private access, freshness reminder | Never claim the cited edition is the latest |
| `LocalStoreError::UnavailableLocally` (offline or `--offline`) | `UNAVAILABLE LOCALLY` | "Not stored on this machine (unavailable locally). It may still exist on other branches; reconnect to fetch or pin it for offline use." | **Never** say "missing from collection" or "deleted" |
| Online; peers returned `NotFound`, `Unreachable`, or `TimedOut` | `UNAVAILABLE FROM REACHABLE PEERS` | "Not stored locally, and none of the N reachable peers supplied it right now (counts by unreachable / timed out / not held). Retry later or add peer hints." | **Never** claim the item no longer exists anywhere |
| Peer returned `IntegrityMismatch` | `CORRUPT PEER BYTES (DISCARDED)` | "Peer returned bytes whose hash did not match CID `P1`. Discarded without storing; trying another peer..." | **Never** store or display unverified bytes |
| `LocalStoreError::CorruptLocalData` | `LOCAL STORAGE CORRUPT` | "Local disk copy of `P1` failed CID verification. Quarantined locally; reconnect to repair from peers." | Never serve corrupt disk bytes silently |
| Unknown CID version or hash algorithm | `UNVERIFIABLE (UPDATE REQUIRED)` | "Citation uses unsupported hash algorithm `<id>`. Update `collective` to verify this edition." | Never report as corrupt or verified |
| Unknown object envelope version (`envelope-v2`) | `UNSUPPORTED ENVELOPE (UPDATE REQUIRED)` | "Bytes for `B1` are intact (CID verified) but use newer envelope `<v2>`. Update `collective` to read its children." | Never assume empty links or corrupt data |
| Unsupported payload codec stage (`comp-2`, `enc-2`) or entity schema (`book v2`) | `UNSUPPORTED FORMAT (UPDATE REQUIRED)` | "Bytes for `P1` are intact (CID verified) but use unsupported `<stage/schema>` (`<id>`). Update `collective` to open this file." | Never prompt for keys before codec check; never call bytes corrupt |
| Encrypted object, no matching envelope slot or key | `PERMISSION REQUIRED` | "Bytes for `atlas/` are intact (CID verified) but encrypted and your device has no decryption key. Ask a steward for access." | Never call bytes corrupt or missing |
| Wrong key (authenticated encryption tag or key commitment failed on intact bytes) | `ACCESS KEY MISMATCH` | "Bytes for `P1` are intact (CID verified) but could not be decrypted with the supplied key (wrong key or writer-side fault)." | Never penalize the serving peer |
| `ObjectRef::Keyed` pointing to `encryption = none` | `SECURITY REJECTION (DOWNGRADE BLOCKED)` | "Refused to open `P1`: expected encrypted object, found unencrypted plaintext (confidentiality downgrade blocked)." | **Never** display plaintext or offer `--force` bypass |
| Visible `links` disagree with decoded entity references | `VERIFIED WITH LINK WARNING` | "Warning: `B1` has a writer link mismatch (`page-08.txt` omitted from visible links); other branches may not preserve page 8." | Never suppress link-mismatch warnings silently |

## Cross-platform file access: CLI, OS mount, and localhost fallback

A branch library uses familiar tools — Finder, Windows Explorer, PDF readers,
text editors, and shell pipelines — yet OS filesystem drivers vary sharply
across platforms and locked-down public workstations often prohibit driver
installation. The single `collective` binary therefore offers **three
progressive file-access tiers**:

| Tier | Entry command | Platform support & prerequisites | Capabilities | Behavior when offline or missing drivers |
| --- | --- | --- | --- | --- |
| **Tier 1: CLI & subtree checkout** *(baseline)* | `open`, `ls`, `cat`, `export`, `checkout`, `verify` | Linux, macOS, Windows — **zero** drivers or admin privileges | Read, verify, export, and edit a selected subtree offline in a normal local directory (never downloading 50 TB) | Always works; fetches only requested path lazily when online |
| **Tier 2: Native OS mount** *(primary desktop experience)* | `collective mount <collection> <dir>` (`--writable` for local draft overlay) | **Linux:** FUSE (`fusermount3`, unprivileged); **macOS:** FSKit (user-space Apple API via small native Swift shim per [ADR 0004](./0004-implementation-language-and-stored-formats.md), [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)); **Windows:** WinFsp or Windows ProjFS | Browse 50 TB archives as native folders in any app; reads fetch only accessed directory nodes and file chunks on demand; writes go strictly to a local draft overlay until `commit` | Unretained files offline return an OS unavailability error (never fake zero-byte files) with human diagnostics in `collective status`; if no OS driver is installed, prints clear setup guidance and immediately suggests Tier 3 |
| **Tier 3: Built-in localhost browse fallback** *(no-driver fallback)* | `collective browse <collection>` | Linux, macOS, Windows — **zero** drivers or admin privileges | Read-only local web file viewer + optional loopback WebDAV endpoint (mountable natively by Finder, Explorer, and Linux file managers without extra drivers) | Strictly loopback-only (`127.0.0.1` / `[::1]`), **OS-assigned ephemeral port** (`:0`, never hardcoded `:8000`), per-session random bearer token + strict `Host`/`Origin` checks against cross-origin attacks (such as DNS rebinding), read-only by default, stops cleanly on exit |

Keeping Tier 3 loopback-only, ephemeral-port, token-gated, and read-only avoids
the port collisions and cross-origin local-server exposures of hardcoded
`localhost:8000` daemons, while ensuring every branch librarian can click and
read verified books on Day 1 even on locked-down machines where OS mount
drivers cannot be installed.

## Stage 4 walkthrough manifest contract and human usability trials

[ADR 0008](./0008-scorecard-for-evaluating-changes.md#8-ease-of-use) activates
Dimension 8 (**Ease of use**) at **Stage 4** with two strictly separate tracks:
automated CI walkthrough checks and milestone human usability trials.

### Automated walkthrough manifest (`scenarios/walkthrough/`)

Walkthrough manifests live as versioned canonical JSON files under
`scenarios/walkthrough/` (alongside `scenarios/{profiles,smoke,full,holdout}/`
from [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)), covering
the required Day-1 and Day-2 manifests:

1. `day1-public.json` (both `direct` and `tor` profiles)
2. `day1-private-envelope.json` (and `day1-private-grant.json`, `tor` profile)
3. `day2-storage-pin.json` (`direct` and `tor`)
4. `day2-edit-publish.json` (online setup joining and pinning `town-history/`
   while leaving `atlas/` unretained -> disconnected offline `checkout`, edit,
   `status`, and `commit` -> reconnected online `publish`, `direct` and `tor`)
5. `day2-delegate-revoke.json` (scoped `B1` delegation without `A`; online
   setup -> disconnected offline `access list`, `access revoke`, and `commit`
   -> reconnected online `publish` of `R2`/`E2`, `tor`)
6. `day2-verify-offline.json` (online setup pinning `town-history/` while
   leaving `atlas/` unretained and staging local fault fixtures -> disconnected
   offline verification of `R1` plus `UnavailableLocally`, `CorruptLocalData`,
   unsupported codec, `PermissionRequired`, and `ObjectRef::Keyed` downgrade
   rejection)
7. `day2-verify-online-faults.json` (separate online peer-fault manifest
   exercising `IntegrityMismatch` corrupt peer bytes discarded without storing,
   fallback to a healthy peer, and unreachable/timed-out peer reporting,
   `direct` and `tor`)

Illustrative canonical JSON manifest structure (`day1-public.json`):

```json
{
  "schema_version": 1,
  "id": "day1-public-first-page",
  "workflow": "day1_public",
  "profile": "direct",
  "environment": {
    "clean_machine": true,
    "mount_driver_available": false,
    "network": "loopback_direct"
  },
  "fixture": {
    "seed_branches": 2,
    "collection": "county-archive",
    "edition_root": "R1",
    "dataset_fixture": "town-history-v1"
  },
  "step_budget": {
    "rubric": "adr-0008-v1",
    "max_steps": 4
  },
  "steps": [
    {
      "id": "install-binary",
      "actor": "newcomer",
      "rubric_category": "install",
      "step_count": 1,
      "action": { "kind": "install_package", "target": "collective" },
      "assertions": { "exit_code": 0 }
    },
    {
      "id": "transfer-public-link",
      "actor": "newcomer",
      "rubric_category": "out_of_band_transfer",
      "step_count": 1,
      "transferred_artifacts": ["collection_link_public"],
      "assertions": { "contains_secret_material": false }
    },
    {
      "id": "join-collection",
      "actor": "newcomer",
      "rubric_category": "cli_command",
      "step_count": 1,
      "command": ["collective", "join", "${collection_link_public}"],
      "assertions": {
        "exit_code": 0,
        "stdout_contains": ["Network: Direct", "verified edition R1"],
        "local_store": {
          "donated_budget_bytes": 0,
          "objects_not_fetched": ["atlas"]
        }
      }
    },
    {
      "id": "open-verified-page-7",
      "actor": "newcomer",
      "rubric_category": "open_and_verify",
      "step_count": 1,
      "command": [
        "collective",
        "open",
        "county-archive/town-history/page-07.txt"
      ],
      "assertions": {
        "exit_code": 0,
        "stdout_contains": ["1890", "VERIFIED against edition R1"],
        "local_store": { "corrupt_bytes_stored": 0 }
      }
    }
  ]
}
```

### Anti-gaming CI rules

The Stage 4 CI walkthrough runner executes every manifest against the real
`collective` binary inside a clean container or VM and enforces six mechanical
guards so step counts and offline guarantees stay trustworthy:

1. **Truly clean newcomer environment:** The test machine starts with zero
   `collective` binaries, zero config files, zero pre-generated keys, and an
   empty `LocalStore`. `fixture` provisions only *remote* community branch
   peers, never newcomer state.
2. **One subcommand per CLI step:** `cli_command` and `open_and_verify` steps
   invoke a single command argument list (`collective <subcommand> ...`)
   without shell chaining (`&&`, `;`, subshells, or helper scripts hiding
   multiple commands).
3. **Runner-derived step counting:** The runner derives the expected count of
   every executed newcomer step directly from its `rubric_category` rather than
   trusting manifest-declared numbers: `1` per `install`, `cli_command`,
   `config_edit`, `setup_or_mount`, or file-open step (`open_and_verify` /
   `open_file`), and `transferred_artifacts.length` (minimum `1`) per
   `out_of_band_transfer` step. Any unrecognized category, missing count, or
   step whose declared `step_count` disagrees with the runner-derived count
   fails validation, and the summed derived newcomer total must stay
   `<= step_budget.max_steps` (checked against `scorecard/thresholds.json`).
   Non-newcomer fixture steps (such as a steward enrolling a Reader Card on a
   remote peer) may never execute on the newcomer machine.
4. **Secret-hygiene and Tor-only transport verification:** CI asserts zero raw
   key material in command-line arguments (`argv`) or unmarked stdout, and
   verifies `direct_tcp_dials == 0` for every `tor`-profile manifest and
   Tor-locked collection.
5. **Strict offline-phase isolation across all transports:** Manifests with
   offline verification (`day2-verify-offline.json`) or offline editing and
   revocation phases (`day2-edit-publish.json`, `day2-delegate-revoke.json`)
   first establish retained local state in an explicit online setup phase, then
   instruct the runner to sever all network transports and close any active
   peer connections before entering the offline phase. Throughout every offline
   phase, the runner enforces `peer_requests_total == 0` across every transport
   (direct TCP, Tor, and reused connections), independently of the Tor-only
   `direct_tcp_dials == 0` guard. Online peer-fault cases (such as corrupt peer
   bytes triggering `IntegrityMismatch`) run separately in
   `day2-verify-online-faults.json` so offline assertions stay unmixed.
6. **CI runtime never substitutes for human time:** The runner logs
   `ci_scripted_duration_ms` strictly as CI hygiene (catching hangs or slow
   startup) and writes `"human_ttfp_p50_s": null` unless paired with a human
   trial record.

### Pairing with milestone human usability trials

Scripted CI catches broken flags, hidden prerequisites, and step regressions on
every PR, but cannot tell whether a real librarian understands the words on the
screen. At Stage 4 activation — and before major CLI, onboarding, shareable
link, or mount UX releases — Collective runs **timed human usability trials**
per [ADR 0008](./0008-scorecard-for-evaluating-changes.md):

- **Participants & setup:** At least `N = 5` first-time participants unfamiliar
  with Collective (prioritizing community librarians, archivists, and
  volunteers across Linux, macOS, and Windows) on clean machines using **only**
  published user documentation and the exact same link/invite fixtures as the
  walkthrough manifests.
- **Trial protocol & censoring:**
  - **Day-1 task** (install to verified page 7) runs with a fixed cap
    `T_cap = 900 s` (15 minutes). Record exact elapsed seconds; any participant
    who fails or requires facilitator intervention counts as incomplete and is
    **right-censored above `T_cap`** when computing nearest-rank
    `human_ttfp_p50_s` (never dropped from the median, per
    [ADR 0008](./0008-scorecard-for-evaluating-changes.md)).
  - **Day-2 comprehension tasks** cover (a) setting a 500 GB budget and pinning
    `town-history/`, (b) editing page 7 offline, committing locally, and
    publishing online (verifying participants correctly distinguish "saved
    locally" from "confirmed on another branch"), (c) delegating `town-history/`
    without exposing `atlas/` and revoking a volunteer, and (d) verifying cited
    edition `R1` offline and accurately interpreting `UnavailableLocally`
    versus `Permission required`.
- **Feedback loop back into manifests:** Permanent trial records commit under
  `scorecard/records/usability-YYYY-MM-*.json` citing the tested `git_commit`
  and `walkthrough_manifest_sha256`, reporting `human_ttfp_p50_s`,
  `human_completion_rate`, per-task success rates, and friction notes tagged to
  specific manifest step IDs. If human trials uncover an uncounted real-world
  prerequisite (such as an OS installer prompt or driver setup step), that step
  is added to the walkthrough manifest so CI step counts remain honest.

## Alternatives considered

| Decision area | Chosen approach | Main alternative(s) | Why the chosen approach won |
| --- | --- | --- | --- |
| **Shareable onboarding artifact** | Single non-secret `collective://public/...` or `collective://envelope/...` link; passphrase-protected `*.collective-grant` file for bearer delegations | Separate peer ID, `.onion` URL, and `<cid>:<key>` strings; or single bearer URL carrying raw secret keys | Separate strings double onboarding steps and error rates; raw secret URLs leak capabilities into chat logs, browser histories, and shell histories |
| **First-run daemon & storage defaults** | Auto-initialize identity and managed local host in reader mode (`0 B` donated, bounded `1 GB` cache); explicit opt-in for storage donation | Manual `init` + `daemon` + DB setup; or silently donating 10% of free disk on install | Manual plumbing hurts Day-1 usability; silent disk donation violates [ADR 0001](./0001-decentralized-local-first-storage.md) user consent |
| **Transport privacy default** | Clear `Direct` default for public links with unmistakable badge, `--tor-only` flag, and structural Tor-only lock whenever requested or required by `net=tor` | Global Tor-only by default for all links; or mandatory interactive prompt on every join | Global Tor-only penalizes Day-1 public library speed (Arti bootstrap + circuit RTT); mandatory prompts add extra friction; structural Tor lock prevents silent clearnet fallback where privacy is requested |
| **Private collection onboarding** | Recipient-bound `Reader Card` + `E1'` envelope (default) plus passphrase-protected `.collective-grant` file for pre-install one-off delegation | Pre-shared collection password only; or bearer links only | Pre-shared passwords cannot revoke one volunteer without re-sharing passwords to every branch; bearer-only links fail on `E1 -> E2` updates and risk casual leakage |
| **No-driver file access** | Three tiers: CLI/`checkout`, native OS mounts (`FUSE`/`FSKit`/`WinFsp`), and built-in loopback ephemeral-port token-gated `browse` (web + WebDAV) | Require OS mount driver upfront; or manual localhost HTTP server on hardcoded `:8000` | Requiring drivers blocks locked-down workstations on Day 1; hardcoded unauthenticated `:8000` servers collide and expose local files to untrusted browser tabs |
| **Stage 4 evaluation** | Clean-machine canonical JSON manifests + anti-gaming CI checks paired with milestone human trials (`human_ttfp_p50_s`) | Scripted CI timing as usability metric; or informal ad-hoc demos only | Scripted CI speed hides human confusion; ad-hoc demos allow step-count creep and broken onboarding regressions between milestones |

## Costs, compatibility, and when to revisit

**Costs we accept:**

- **Managed background host lifecycle:** Automatically starting and
  communicating with the local host over a user-private IPC socket across
  Linux, macOS, and Windows adds packaging and lifecycle care inside
  `collective-cli` compared to telling users to run a separate daemon terminal.
- **Two extra steps for zero-secret private onboarding:** Requiring a newcomer
  to share their public Reader Card (`6 steps` vs. `4` for public links) trades
  two small actions for eliminating out-of-band secret leakage and enabling
  automatic `E1 -> E2` forward revocation.
- **Maintaining three file-access tiers:** Supporting CLI/`checkout`, native OS
  mounts (`collective-mount`), and the loopback `collective browse` fallback
  broadens `collective-cli`'s UX surface, though all three call the exact same
  core reader and verifier in `collective-host`.
- **Two-track Stage 4 governance:** Maintaining clean-machine walkthrough CI
  containers and running timed human usability trials with external volunteers
  requires real coordination at milestones.

**Compatibility impact.** Nothing in this record alters stored object bytes,
CID verification rules, or access envelope cryptography
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
CLI subcommand wording, link query parameters, and walkthrough manifest schemas
can evolve across major UX iterations without invalidating archived editions or
root citations (`R1`), though shareable URI schemes (`collective://...`) and
`.collective-grant` file formats will be versioned under `spec/formats/` once
frozen.

**Revisit this decision if:**

- Milestone human usability trials show newcomers frequently misunderstand
  `Direct` versus `Tor-only` privacy badges, warranting either a first-run
  interactive choice or making `Tor-only` the global default once Arti
  bootstrap latency becomes negligible;
- Human trials show the `Reader Card` + envelope exchange creates too much
  friction for non-technical library staff, warranting an authenticated
  short-lived pairing code flow that still enrolls device public keys without
  exposing collection root keys;
- Operating-system sandboxing makes built-in loopback WebDAV unreliable across
  platforms, warranting shifting Tier 3 exclusively to the local web browser
  viewer plus `collective checkout`; or
- Real-world branch workflows reveal an additional core Day-2 task (such as
  merging conflicting offline corrections across two branches) that merits
  graduating into Stage 4 walkthrough manifests once mutable naming and merge
  ADRs land.
