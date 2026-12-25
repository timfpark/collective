# Working in `crates/`

Follow the [repository guidance](../AGENTS.md). Before modifying any crate,
read its `crates/<crate>/README.md` and crate root (`src/lib.rs` or
`src/main.rs`). Whenever a crate's public boundary, modules, or classification
changes, update `crates/<crate>/README.md` in the same PR (required by
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md) and
enforced by [`tools/check-workspace-deps`](../tools/check-workspace-deps)).
Do not add per-crate `crates/<crate>/AGENTS.md` files; keep crate-specific
details in `crates/<crate>/README.md`.

## Workspace rules (ADR 0007)

Every workspace member declares `kind` and `runtime` under
`[package.metadata.collective]` in `Cargo.toml`. Rules apply uniformly across
`[dependencies]`, `[dev-dependencies]`, `[build-dependencies]`, and
target-specific dependencies with zero allowlists:

- **Kinds:**
  - `kit` (`lib` only, zero workspace dependencies): `collective-runtime`.
  - `contract` (`lib` only, depends only on `contract`/`kit`):
    `collective-object`, `collective-storage`, `collective-transport`.
    `collective-storage` and `collective-transport` never depend on each other.
  - `implementation` (`lib` only, depends only on `contract`/`kit`):
    `collective-host`, `collective-sim`, and future runtime/storage/network/OS
    adapters. **Zero sibling `implementation` dependencies.**
  - `binary` (`bin` only, never depended on): composition roots
    (`collective-sim-cli`, future `collective-cli` and `collective-parity`).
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
