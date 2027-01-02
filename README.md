# Collective

Collective is a local-first, peer-to-peer storage project. Our goal is to
help people and communities share and preserve a directory of files even
when it grows too large for any one computer.

## Vision

Here's the experience we're working toward, beyond
[today's preview](#project-status).

### A blog on one laptop

Sam's personal web starts with a directory on his laptop, `web/blog/`.
It holds `index.html` and a handful of posts he writes in HTML. He uses
his usual editor and previews the blog in a browser. Each commit saves a
snapshot of the directory, even offline. For now, Sam is the only reader.

### One directory across the house

Over the years, Sam adds vacation videos in `web/vacations/` and music
he records himself in `web/music/`. Eventually `web/` no longer fits on
any one computer in the house.

Sam runs Collective on his laptop, desktop, and home server. They connect
directly to each other over Tailscale. Even on this trusted network,
Collective authenticates both ends of each connection and checks
permissions on every request.

Sam chooses how much space to use on each computer and keeps each part of
`web/` on two different machines. If one fails, he can restore its files
from the others. He keeps the blog on his laptop for offline writing and
can open a video by name without knowing which computer holds it.

### Sharing one trip with friends

After a trip to the coast, Sam selects the friends who went with him and
generates an invitation URL. Collective checks each friend's identity
before accepting a connection. A forwarded URL alone won't let anyone
else in.

Sam trusts those friends to connect directly to his computer, but the
invitation doesn't put them on his home network. As in Iroh, a relay can
help the peers reach each other and carry encrypted traffic if a direct
path isn't available. Either way, Sam gives his friends read-only access
to `web/vacations/coast/`, not the rest of `web/`.

### Backups in two homes

All three of Sam's computers are under one roof. He and his friend Maya
agree to keep backups for each other. Sam sets aside space on his machines
for Maya's mountain biking videos. She does the same for his vacation
videos. The backups are encrypted, so Maya can help Sam restore every
trip but can watch only the one he shared with her.

### A blog anyone can follow

Sam writes about the trip and makes just `web/blog/` public. Anyone can
download the blog and read it in a browser. The videos and music stay
private.

Readers can follow the blog to get notified when Sam publishes a new
commit. They can fetch just what changed and verify the new snapshot.
A link to a particular commit still identifies the exact version they
read. Readers who choose to host a copy can keep the blog available even
when Sam's computers are offline.

## Our goals

**Git's data model, not Git's user experience.** A collection is a body of
work, not the computer it lives on. Anyone with an authorized copy should
be able to build on it offline without managing branches or overwriting
someone else's work. Only an authorized publisher can choose the next
release for followers. Sharing files from a computer is a separate choice.

- **Share the cost of hosting.** Let each participant decide how much storage
  to contribute and which data to keep close. No one should have to host a
  complete copy to participate.
- **Work with familiar tools.** Let people browse a large dataset as files
  and directories and fetch only the parts their applications need.
- **Keep local work independent of the network.** Make it possible to read
  retained data and stage changes offline, then share updates when connected.
- **Keep access under the owner's control.** Let people decide who can
  connect and which files each person can read.
  Helping store someone's data should not require permission to read it.
  People should be able to move their data to another host without losing
  access to it.
- **Make collaboration verifiable.** Give each snapshot a stable identity so
  people can check what they received, build on one another's work, and refer
  back to an earlier version.
- **Preserve data as participants come and go.** Help communities notice
  when too few copies remain and restore coverage before data is lost.

## Project status

Today's preview shares public snapshots on one computer. Tailscale and
Iroh illustrate the connections in the story, not integrations we've
adopted. Direct connections for private groups would require revisiting
our [current routing rules](./docs/adrs/0022-peer-session-authentication.md#from-a-referral-to-a-decision).

Collective is in active workspace implementation. The foundational Rust
workspace crates — deterministic execution primitives, `#![no_std]` stored
objects and draft format test vectors, local storage and peer transport
contracts, schema-agnostic Merkle DAG host orchestration (including edits,
commits, retirement, and naive replication), and the deterministic simulator —
are implemented and tested in CI. On each pull request, the
[Stage 2 scorecard](./scorecard/README.md#status) checks opening speed,
durability, hosting cost, and edit cost.
The [filesystem contract](./crates/collective-fs/README.md) checks
namespaced application schemas and child links, and reads and writes
bounded draft files, data objects, and directories. It builds reproducible
public snapshots from in-memory paths and bytes. Readers can resolve
relative paths from one snapshot, list directories without opening their
children, and verify just the data needed for a file or byte range. The
[public filesystem v1 checks](./spec/README.md#check-public-filesystem-v1)
exercise the separate reader and writer used for local editions, not the
preview's draft formats. The
[Tokio adapter](./crates/collective-tokio/README.md)
supplies clocks, randomness, and task scheduling for standalone hosts, and the
[HTTP/1.1 peer client and server](./crates/collective-http/README.md) exchange
bounded requests and replies on supplied byte streams. An opt-in bulk
stream experiment uses in-memory connections, not the CLI preview. A
[non-shipping harness](./crates/collective-parity/docs/external/README.md)
checks loopback TCP object exchange and compares verified filesystem reads
in simulation with separate `collective` processes on one machine.
Separate tests use temporary identities to check TLS authentication in
memory and verify that a peer move ends HTTP connection reuse over
loopback TCP. The [R1 lab example](./crates/collective-parity/docs/external/r1.md)
has separate, restricted LAN commands for a future supervised test. The
`collective` preview remains plaintext and loopback-only.
The [account storage library](./crates/collective-storage-fs/README.md)
encrypts local records, checks private file access and can keep storage
keys in the [macOS Data Protection Keychain](./platform/macos/README.md)
or an [enrolled KeePassXC vault on Linux](./crates/collective-storage-fs/docs/external/linux.md).
Its SQLite adapter flushes verified objects, metadata, pins and deletions
together. After an interruption it checks a protected copy before
recovering the account. It enforces both a logical byte budget and a
disk limit. The [working-folder catalog](./crates/collective-working-folder/README.md)
uses protected account records to recognize a folder after restart and
keep each local edition number tied to its original commit. The internal
[save operation](./crates/collective-cli/docs/internal/README.md#saving-and-recovering)
checks a whole folder against its last saved edition and keeps the reviewed
files, history and protection against eviction together. The separate
[storage commands](./crates/collective-cli/docs/external/storage.md)
can prepare, verify and back up a protected account store, rotate its
local key or permanently retire that store after confirmation. An
offline restore uses a new location and key and stays read-only until
the original history and folder identities can be checked. No command
yet registers a folder or saves an edition. The preview needs no storage
setup.
The [storage parity check](./crates/collective-parity/docs/external/storage-parity.md)
compares the same public test objects in memory, in simulation and on
disk. It interrupts real SQLite writes using disposable keys, not a
user's account or key service.
The [storage trial](./crates/collective-storage-trial/README.md) uses
the record protection with disposable keys and synthetic data. The preview
still keeps objects in memory.
The format library supports the frozen [public object and history formats](./spec/README.md#check-the-frozen-public-formats)
and [public collection records](./spec/README.md#check-public-collection-v1).
It can verify signed releases offline. The host library also checks
[public release evidence](./crates/collective-host/docs/external/peer.md#public-release-reads)
over supplied, verified sessions in memory. The preview still uses drafts.
Non-loopback TCP, Tor, production-qualified disk storage, durable filesystem
editions and filesystem mounts are not yet available in `collective`.
The separate [Linux mount trial](./crates/collective-mount/docs/external/README.md)
uses only synthetic public snapshots. Native verification is pending. The
[architecture decision records](./docs/adrs/README.md) track the choices we
make, the alternatives we consider, and the trade-offs we accept along the way.

You can [install and remove the experimental `collective` command](./crates/collective-cli/docs/external/README.md)
without administrator access. The separate
[controlled prototype packages](./docs/prototype-packages.md) still need
human signing and real platform checks. On Linux and macOS,
[open a page in four steps](./crates/collective-cli/docs/external/README.md#four-step-quickstart)
using one public link.
`collective share --as blog <directory>` asks before sharing a frozen
public snapshot with anyone on this machine. Review every file, including
hidden ones. [Share up to four snapshots](./crates/collective-cli/docs/external/README.md#share-a-directory-and-withdraw-it),
each confirmed separately. `collective shares` lists them,
`collective link --share blog` repeats the blog link and
`collective unshare blog` withdraws only that offer. `serve` and
`unserve` still work as aliases.
`collective open <link> <path>` reads one verified file from a public snapshot
on this machine. For repeated browsing and reads, `collective join <link>`
verifies the snapshot's root directory over loopback. Keep up to eight
readers in memory at one `reader>` prompt or in an explicitly started
foreground `collective host`. Choose a local name with
`collective join --as sam-blog '<link>'` or change it later with
`collective rename blog sam-blog`. Use `collective ls <alias>` to list a
directory without fetching its files and `collective open <alias>/<path>`
to read from that snapshot. Without a host, keep the `join` terminal
and the first `share` terminal open separately. Closing the first
`share` terminal ends **all** its offers. `collective status` shows who
owns each session and what others can fetch.
`collective leave <alias>` closes just that reader, even if
you are sharing the same snapshot. Ctrl-C ends what that terminal owns;
`collective stop` ends all sessions for your account. Reading donates no
space and serves nothing.

## Repository layout

- [`crates/`](./crates/README.md) — Rust workspace crates defined in
  [`Cargo.toml`](./Cargo.toml), each documenting its own responsibility in
  `crates/<crate>/README.md`.
- [`spec/`](./spec/README.md) — language-neutral stored-format byte
  specifications (`spec/formats/`) and binary/JSON test vectors
  (`spec/vectors/`).
- [`scenarios/`](./scenarios/README.md) — versioned simulation scenario
  manifests (`scenarios/smoke/`) and calibrated direct/Tor link profiles
  (`scenarios/profiles/`).
- [`scorecard/`](./scorecard/README.md) — eight-dimension scorecard thresholds,
  locked canonical JSON baselines (`scorecard/baselines/`), and permanent ADR
  comparison records. [Find experiment results by question](./scorecard/records/README.md#experiment-results-by-question).
- [`docs/adrs/`](./docs/adrs/README.md) — accepted architecture decision
  records and cross-crate documentation.
- [`tools/`](./tools/check) — repository verification entrypoint
  ([`./tools/check`](./tools/check)), workspace dependency policy checker
  ([`./tools/check-workspace-deps`](./tools/check-workspace-deps)), and Clippy
  edge overrides.

## Development

The [dev container](./.devcontainer/devcontainer.json) installs
`markdownlint-cli2` through Microsoft's npm proxy alongside the pinned Rust
toolchain from [`rust-toolchain.toml`](./rust-toolchain.toml) (`rustc`,
`cargo`, `rustfmt`, and `clippy`). Run [`./tools/check`](./tools/check) from
the repository root to lint Markdown, run the
[`tools/check-workspace-deps`](./tools/check-workspace-deps) policy checker
and its self-tests, verify the Rust toolchain, and check formatting,
`#![no_std]` compilation, dual-pass Clippy, and tests. It also runs both
PR smoke scenarios (`stage1-opening-speed` and `stage2-edits-and-departures`)
and compares the results against the [active scorecard](./scorecard/README.md#status)
baseline and thresholds separately for direct and simulated Tor links.
The [PR safeguards](./scorecard/README.md#pr-safeguards) check disclosure,
retained access, storage limits and the first verified page without
running the installed walkthrough twice.
To run the check outside the container, use the same npm registry, tool
versions, and Rust toolchain as the
[Dockerfile](./.devcontainer/Dockerfile).
On macOS, install the Xcode command line tools for the in-process Swift
bridge. Ordinary builds and tests need no signing identity.

Run [`./tools/check-doc-indexes`](./tools/check-doc-indexes) from the
repository root to check the [ADR index](./docs/adrs/README.md#records)
and [experiment reports](./scorecard/records/README.md#add-a-result)
offline, without building or running experiments. It checks ADR filenames
and subsystems, follows amendment links in `Status` both ways, and pairs
`**Follow-up:**` with `**Earlier result:**`. Ordinary citations do not
declare a follow-up.

[GitHub Actions](./.github/workflows/ci.yml) runs `./tools/check` in the
dev container on pull requests, pushes to `main` and tags. Pushing to a
PR branch triggers one check, not a second push build. CI can reuse
[compiled dependencies](./docs/check-timing.md#read-a-ci-check) from `main`.
The separate [unsigned macOS checks](./.github/workflows/macos.yml) test
the Swift Keychain bridge, storage parity and bundle packaging on pushes
to `main`, on relevant pull requests and on demand. They fetch crates through the
[Microsoft proxy](./.github/cargo-proxy.toml) in a temporary Cargo home.
They do not replace verification with a [signed bundle](./platform/macos/README.md).

To see what took time, read the summary at the end of `./tools/check` or
reopen the local record with `node tools/dx <record.json>`. See
[check timings](./docs/check-timing.md) for the phase boundaries, opt-out
and overhead check. [Local coverage](./docs/check-timing.md#measure-coverage-separately)
is a separate, optional run, not part of `./tools/check`.
The [build benchmark](./docs/check-timing.md#benchmark-a-revision)
measures clean releases and warm edits separately, nightly on changed
`main` or on request. [Preview the daily dashboard](./docs/check-timing.md#explore-the-daily-dashboard)
to compare build, test and coverage measurements by UTC day.
