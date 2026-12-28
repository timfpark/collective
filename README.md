# Collective

Collective is a local-first, peer-to-peer storage project. Our goal is to help
communities use, improve, and preserve datasets larger than any one member
can store, without depending on a single host.

## Vision

Imagine a group of libraries collectively preserving a 50 TB collection of
public-domain books. A small branch can spare 500 GB. It chooses to keep the
local history collection available offline and contributes the rest of that
space to help preserve books held by other branches.

Readers can use these collections like they use filesystems on their computer,
allowing them to utilize tools they already know. They can also donate a portion
of their storage to the service.

These collections are also meant to be living. A volunteer, utilizing
simpler git-like tools can correct an archived transcription or share
a new edition.

The collections are also version controlled. A researcher can still retrieve and
verify the exact edition cited in a paper years earlier.

The collections are also durable beyond the lifetime of a specific entity.
If the library that started the archive can no longer host it, the others
can keep it available from the copies they maintain. The data structures it uses
are built to allow them to evolve.

## Our goals

- **Share the cost of hosting.** Let each participant decide how much storage
  to contribute and which data to keep close. No one should have to host a
  complete copy to participate.
- **Work with familiar tools.** Let people browse a large dataset as files
  and directories and fetch only the parts their applications need.
- **Keep local work independent of the network.** Make it possible to read
  retained data and stage changes offline, then share updates when connected.
- **Keep access under the owner's control.**
  Helping store someone's data should not require permission to read it.
  People should be able to move their data to another host without losing
  access to it.
- **Make collaboration verifiable.** Give each snapshot a stable identity so
  people can check what they received, build on one another's work, and refer
  back to an earlier version.
- **Preserve data as participants come and go.** Help communities notice
  when too few copies remain and restore coverage before data is lost.

## Project status

Collective is in active workspace implementation. The foundational Rust
workspace crates — deterministic execution primitives, `#![no_std]` stored
objects and draft format test vectors, local storage and peer transport
contracts, schema-agnostic Merkle DAG host orchestration (including edits,
commits, retirement, and naive replication), and the deterministic simulator
with Stage 1 pull-request scorecard comparison — are implemented and tested in
CI. The [filesystem contract](./crates/collective-fs/README.md) checks
namespaced application schemas and child links, and reads and writes
bounded draft files, data objects, and directories. It builds reproducible
public snapshots from in-memory paths and bytes. Readers can resolve
relative paths from one snapshot, list directories without opening their
children, and verify just the data needed for a file or byte range. The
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
loopback TCP. The `collective` preview remains plaintext.
Non-loopback TCP, Tor, disk storage,
frozen durable stored formats, and filesystem mounts are not yet built. The
[architecture decision records](./docs/adrs/README.md) track the choices we
make, the alternatives we consider, and the trade-offs we accept along the way.

You can [install and remove the experimental `collective` command](./crates/collective-cli/docs/external/README.md)
without administrator access. On Linux and macOS,
[open a page in four steps](./crates/collective-cli/docs/external/README.md#four-step-quickstart)
using one public link.
`collective serve <directory>` asks before sharing one frozen public snapshot
with anyone on this machine, and `collective unserve` withdraws it.
`collective open <link> <path>` reads one verified file from a public snapshot
on this machine. For repeated browsing and reads, `collective join <link>`
verifies the snapshot's root directory over loopback and keeps a reader in
memory at a `reader>` prompt (`help`, `ls`, `open <path>`) or in an explicitly
started foreground `collective host` (`collective ls <alias>`,
`collective open <alias>/<path>`), listing directories without fetching their
files. `join` and `serve` stay in the foreground unless you already started
`collective host`. `collective status` shows who owns each session and what
others can fetch. `collective leave <alias>` closes just the reader, even if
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
  comparison records (`scorecard/records/`).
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
`#![no_std]` compilation, dual-pass Clippy, tests, and the Stage 1 smoke
scorecard comparison. To run the check outside the container, use the same npm
registry, tool versions, and Rust toolchain as the
[Dockerfile](./.devcontainer/Dockerfile).

[GitHub Actions](./.github/workflows/ci.yml) runs the same command in the
dev container on pushes and pull requests.
