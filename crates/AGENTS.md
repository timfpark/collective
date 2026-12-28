# Working in `crates/`

Follow the [repository guidance](../AGENTS.md). Before modifying any crate,
read its `crates/<crate>/AGENTS.md`, `crates/<crate>/README.md`, relevant
breadcrumbs under `crates/<crate>/docs/` (`external/` for callers, `internal/`
for contributors), and crate root (`src/lib.rs` or `src/main.rs`).

## Per-crate documentation

Keep per-crate documentation lightweight, scannable, and conflict-resistant by
separating slim crate metadata, short external/internal breadcrumb maps, and
deep Rust doc comments:

- **Per-crate `docs/` layout:** Every workspace crate maintains a
  `crates/<crate>/docs/` directory with two subdirectories:
  - `crates/<crate>/docs/external/` — short breadcrumb documentation for the
    interface the crate exposes to external clients (public traits, types,
    entrypoints, and error/boundary invariants for library crates; CLI
    subcommands, flags, manifest inputs, and output schemas for binary crates).
    Always includes `docs/external/README.md` as its entrypoint index, with
    concise per-subsystem topic files when a crate has multiple distinct public
    areas.
  - `crates/<crate>/docs/internal/` — short breadcrumb documentation for
    internal interfaces, module layout, cross-module invariants, state/lock
    choreography, and test-double internals used when modifying the crate.
    Always includes `docs/internal/README.md` as its entrypoint index, with
    concise per-subsystem topic files where warranted.
- **Short breadcrumbs in `docs/`, deep documentation in code:** Keep Markdown
  files under `docs/external/` and `docs/internal/` concise and scannable:
  orientation maps, module-to-responsibility pointers, and key invariants that
  help an agent jump straight to the right source files. Keep detailed API
  documentation (parameter semantics, edge cases, exact contracts) in Rust
  `///` and `//!` doc comments next to the functions and types in `src/`. Avoid
  copying signatures or exhaustive symbol lists into Markdown.
- **Slim `crates/<crate>/README.md`:** Factor detailed public-boundary prose
  out of `README.md` into `docs/external/` and internal architecture notes into
  `docs/internal/`. Keep `crates/<crate>/README.md` short: the `- **Kind:**`
  and `- **Runtime:**` metadata lines (required by
  [ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md) and
  enforced by [`tools/check-workspace-deps`](../tools/check-workspace-deps)),
  workspace dependencies, a concise responsibility summary, and relative links
  to `./docs/external/README.md` and `./docs/internal/README.md`. Keep the
  corresponding row in [`crates/README.md`](./README.md) up to date.
  `tools/check-workspace-deps` checks that the catalog links to each
  `./<crate>/README.md`.
- **Static per-crate `crates/<crate>/AGENTS.md`:** Every workspace crate
  maintains a short, static `crates/<crate>/AGENTS.md` pointing agents to
  `../AGENTS.md`, `./README.md`, `./docs/external/README.md`, and
  `./docs/internal/README.md`, and reminding contributors to keep `docs/` in
  sync when interfaces change. Keep `crates/<crate>/AGENTS.md` strictly static
  — link only to the `docs/external/` and `docs/internal/` indexes, never
  enumerate individual topic files — so routine feature PRs edit `docs/`
  without touching `**/AGENTS.md` (which triggers
  [`.fabrica/config.yml`](../.fabrica/config.yml)'s `merge.require_human_paths`
  gate).
- **Maintenance invariant:** PRs changing a crate's public or internal module
  boundary must update the affected files in `docs/external/` or
  `docs/internal/` in the same PR, and update `crates/<crate>/README.md` when
  classification, workspace dependencies, or top-level responsibility changes.

## Workspace rules (ADR 0007)

Use [`crates/README.md`](./README.md) as the authoritative workspace crate
catalog. Every member declares `kind` and `runtime` under
`[package.metadata.collective]` in `Cargo.toml`. Rules apply uniformly across
`[dependencies]`, `[dev-dependencies]`, `[build-dependencies]`, and
target-specific dependencies with zero allowlists:

- **Kinds:**
  - `kit` (`lib` only, zero workspace dependencies): reusable primitives
    such as `collective-runtime`.
  - `contract` (`lib` only, depends only on `contract`/`kit`): shared types
    and interfaces. `collective-storage` and `collective-transport` never
    depend on each other.
  - `implementation` (`lib` only, depends only on `contract`/`kit`): protocol
    logic and adapters. **Zero sibling `implementation` dependencies.**
  - `binary` (`bin` only, never depended on): composition roots such as
    `collective-sim-cli`.
- **Runtime tiers:**
  - `no_std`: compiles as `#![no_std]` + `alloc` with `--no-default-features`
    (`collective-object`).
  - `deterministic`: seed-repeatable core crates — zero Tokio, HTTP, Tor, OS
    I/O, wall clocks, OS entropy, or `HashMap`.
  - `io` / `isolated`: edge adapters and binaries; `isolated` crates stay out
    of `workspace.default-members` behind non-default Cargo features.
- **Module-first splitting:** Add new functionality as an internal module in
  the owning crate first; extract a new crate only when crossing a hard
  dependency, `no_std`, or binary boundary.
- **Prefer pure-Rust implementations:** Default to pure-Rust crates and
  protocol implementations over C FFI or system-library dependencies —
  preserving workspace `unsafe_code = "forbid"`, keeping
  [`.devcontainer/Dockerfile`](../.devcontainer/Dockerfile) minimal, and
  enabling isolated in-process test doubles — unless an accepted ADR explicitly
  mandates a specific C library or OS-native API (for example, `libsodium` via
  `alkali` or macOS `SecItem` under
  [ADR 0026](../docs/adrs/0026-local-store-protection.md), or an explicitly
  evaluated storage engine under
  [ADR 0025](../docs/adrs/0025-local-storage-and-crash-consistency.md)).

## Module size and splitting

Keep individual Rust files cohesive and reviewable without inflating feature-PR
diffs or causing crate sprawl. These thresholds act as guidance and Stage 7
follow-up triggers rather than a hard [`tools/check`](../tools/check) gate:

- **Dedicated submodules for new code:** Place new subsystems or distinct
  responsibilities in dedicated submodules (`src/<area>.rs` or
  `src/<area>/mod.rs`) rather than appending onto existing large `src/` files,
  while respecting
  [ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md)'s
  module-first rule (extract a new crate only across a hard dependency,
  `no_std`, or binary boundary).
- **Separate large test suites:** Keep large test suites in
  `crates/<crate>/tests/` (integration and contract tests) or dedicated
  `src/<area>/tests.rs` files rather than appending thousands of lines of
  inline `#[cfg(test)] mod tests` onto production `src/` files.
- **Keep unrelated splits out of feature PRs:** Never bundle unrelated
  module-splitting refactors into a feature or bug-fix PR; land file
  decompositions in dedicated refactor PRs.
- **Stage 7 split follow-up trigger:** Whenever a PR creates or modifies a
  `src/**/*.rs` file that finishes above **1,500 production lines** (lines
  excluding `#[cfg(test)]` modules) or **2,500 total lines** — or a
  `tests/**/*.rs` file above **3,000 lines** — Stage 7 follow-up discovery
  should file one `needs-triage` refactor follow-up issue proposing cohesive
  submodule boundaries for that file.
- **Deduplicate before filing:** Check existing open issues first and skip
  creating a new split follow-up if an open issue already proposes splitting
  that module or file.

## Clippy and determinism lints

`[workspace.lints.rust]` forbids `unsafe_code` and denies `unused_must_use`.
Clippy runs in two passes via [`tools/check`](../tools/check):

- **`no_std` and `deterministic` crates** use root [`clippy.toml`](../clippy.toml),
  which bans `HashMap`, `HashSet`, `RandomState`, `Instant`, `SystemTime`,
  `OsRng`, `StdRng`, `rand::rng`/`thread_rng`/`random`, `std::thread::spawn`,
  `std::thread::sleep`, `std::env::var`/`var_os`, and `tokio::select!`. Use
  `BTreeMap`/`BTreeSet` and injected [`collective-runtime`](./collective-runtime/README.md)
  primitives (`Clock`, `RngSource`/`ChaCha20Rng`, `TaskGroup`, FIFO channels
  and semaphores, `select_biased`) instead.
- **`io` and `isolated` crates** use
  [`tools/lints/edge/clippy.toml`](../tools/lints/edge/clippy.toml), which
  permits OS I/O, clocks, threads, environment reads, and Tokio while still
  banning non-portable `StdRng`.

## Blind-host and access boundaries

Per [ADR 0003](../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md), and
[ADR 0010](../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md):

- Storage, transport, and host replication/GC boundaries accept only bare `Cid`
  values and host-visible `links`, never `ObjectKey`, `ObjectRef`, or
  application entity schemas.
- Always verify received raw object bytes against their `Cid` *before* parsing
  envelopes or persisting to `LocalStore`.
- Reject confidentiality downgrades (`ObjectRef::Keyed` referencing
  `encryption = none`) and keep `Debug` output redacted for keys and opaque
  payloads.

## Test placement and validation

- Write single-crate unit and contract tests using lightweight deterministic
  doubles (`ManualClock`, `MemoryLocalStore`, `LoopbackPeerTransport`) — never
  add sibling `implementation` dev-dependencies.
- Put multi-implementation integration tests, workload fixtures, and
  cross-process determinism tests in `binary` composition-root crates (such as
  [`collective-sim-cli`](./collective-sim-cli/README.md)).

```sh
./tools/check-workspace-deps
cargo test --locked -p <crate>
./tools/check
```
