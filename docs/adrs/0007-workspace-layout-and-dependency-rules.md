---
title: Workspace layout and dependency rules
description: How Collective organizes its Cargo workspace into single-responsibility crates classified by architectural kind and runtime tier, with automated enforcement.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - workspace
  - rust
  - architecture
  - determinism
estimated_reading_time: 15
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Organize Collective's Rust **Cargo workspace** (a group of related Rust
packages sharing one lockfile and build configuration) using purposeful,
**single-responsibility crates** classified along **two orthogonal axes**
declared under `[package.metadata.collective]` in every member's `Cargo.toml`.
Reject both extremes: do not split every trait implementation or helper into a
micro-crate upfront, and do not create vague catch-all crates with obscure
names such as `collective-domain`, `collective-core`, `collective-common`, or
`collective-util`.

1. **Axis 1 — Architectural `kind` (dependency shape and separation of
   concerns):** Every workspace member belongs to exactly one of four kinds,
   enforced uniformly across `[dependencies]`, `[dev-dependencies]`,
   `[build-dependencies]`, and `[target.'cfg(...)'.*dependencies]` with zero
   allowlists:
   - **`kit`** (`lib` only): domain-agnostic, reusable runtime-neutral
     primitives (`collective-runtime`). Zero workspace dependencies.
   - **`contract`** (`lib` only): shared domain types, pure stored formats,
     errors, deterministic domain calculations, and port traits
     (`collective-object`, `collective-storage`, `collective-transport`). May
     depend only on `contract` and `kit` crates. `collective-storage` and
     `collective-transport` stay mutually independent so local-first storage
     never imports peer networking.
   - **`implementation`** (`lib` only): concrete protocol logic, simulator
     engine, and runtime/storage/transport/OS adapters (`collective-host`,
     `collective-sim`, `collective-tokio`, `collective-storage-fs`,
     `collective-http`, and isolated optional crates `collective-tor` and
     `collective-mount`). May depend only on `contract` and `kit` crates —
     **zero sibling `implementation` edges**.
   - **`binary`** (`bin` only; never depended on by any crate): executable
     startup, CLI/configuration parsing, composition-root wiring, and
     multi-implementation integration tests (`collective-cli`,
     `collective-sim-cli`, and `publish = false` `collective-parity`). May
     depend on `contract`, `kit`, and allowed `implementation` crates.
2. **Axis 2 — Execution `runtime` (determinism, `#![no_std]`, and heavy-adapter
   isolation):** Every workspace member also declares one runtime tier:
   - **`no_std`**: pure stored formats (`collective-object`); compiles as
     `#![no_std]` with `alloc` (zero Rust standard-library I/O, clocks,
     threads, or networking).
   - **`deterministic`**: runtime-neutral, seed-repeatable contracts, kits,
     core host logic, and simulator engine (`collective-runtime`,
     `collective-storage`, `collective-transport`, `collective-host`,
     `collective-sim`). Zero Tokio, Hyper, HTTP, Tor, OS I/O, wall clocks, OS
     randomness, or `HashMap`.
   - **`io`**: standard production I/O adapters (`collective-tokio`,
     `collective-storage-fs`, `collective-http`) and default binaries.
   - **`isolated`**: heavy optional or OS-specific integrations
     (`collective-tor`, `collective-mount`) excluded from
     `workspace.default-members` and wired only behind non-default Cargo
     features on `collective-cli`.
3. **Single shipped host/CLI binary (`collective`):** Because `implementation`
   crates are `lib`-only and `binary` crates are `bin`-only, `collective-host`
   is the library implementing host orchestration, while `collective-cli`
   (`kind = "binary"`) builds the single user-facing `collective` executable
   serving **both** standalone host/daemon mode (for example, `collective
   serve`) and local CLI commands, fulfilling
   [ADR 0004](./0004-implementation-language-and-stored-formats.md)'s
   single-binary installation goal. If headless server deployments ever want a
   stripped daemon-only executable, a thin `binary` crate (such as
   `collective-daemon`) can compose the same `collective-host` library without
   refactoring.
4. **Module-first splitting and crate documentation:** New functionality starts
   as an internal Rust module inside the crate that owns its responsibility.
   Extract a new crate only when crossing a hard dependency/runtime wall, a
   `no_std`/`unsafe` policy boundary, distinct multi-crate fan-in, or a
   standalone binary/harness boundary. Every workspace crate maintains
   `crates/<crate>/README.md` as the single source of truth for its
   responsibility.
5. **Mechanical enforcement in `./tools/check` and CI:** Enforce every rule
   automatically via `#![no_std]` compilation on `no_std` crates,
   `[workspace.lints]` with dual Clippy `disallowed-types` /
   `disallowed-methods` / `disallowed-macros` configs, a `cargo metadata` +
   `cargo tree` workspace policy checker (`tools/check-workspace-deps`), and
   separate-process identical-seed trace verification.
6. **Non-crate assets outside `crates/`:** Keep language-neutral format specs,
   byte test vectors, and independent second-language verifiers under `spec/`,
   versioned simulation scenarios and calibrated profiles under `scenarios/`,
   and scorecard thresholds, baselines, and comparison records under
   `scorecard/` ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)).

**Scope and exceptions.** This governs the repository layout, every Rust crate
in the Cargo workspace, Cargo feature flags, and `./tools/check` / CI checks.
No Cargo workspace or runtime implementation is added by this record; the
initial `no_std` and `deterministic` crates plus `collective-sim-cli` are
created first, and `io`/`isolated` adapters join as standalone parity, Tor,
and filesystem mounts come online. Platform-native shims required by an
operating system (such as a small Swift extension for macOS FSKit per
[ADR 0004](./0004-implementation-language-and-stored-formats.md)) live outside
`crates/` alongside the `isolated` adapter that bridges them. Concrete Rust
API signatures, codec designs, and CLI subcommand layouts are separate
decisions.

Status: Accepted; amends [ADR 0005](./0005-deterministic-simulated-network.md)
and [ADR 0006](./0006-transport-independent-service-interfaces.md)

*(Amendment note: [ADR 0005](./0005-deterministic-simulated-network.md)
originally placed a one-way dependency from the simulator crate to core host
crates, and [ADR 0006](./0006-transport-independent-service-interfaces.md)
placed a one-way dependency from the Tor crate to the shared HTTP framing
crate. Under this record's zero-sibling-`implementation` rule, both boundaries
are strengthened to contract-mediated composition in `binary` crates:
`collective-sim` and `collective-host` depend only on `contract`/`kit` crates
and are wired by `collective-sim-cli` and `collective-parity`; similarly,
`collective-tor` implements `StreamDialer`/`StreamListener` from
`collective-transport` and is wired into `collective-http` inside
`collective-cli`.)*

## Problem and constraints

[ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0005](./0005-deterministic-simulated-network.md), and
[ADR 0006](./0006-transport-independent-service-interfaces.md) establish four
hard isolation boundaries that code review alone cannot sustain as human
contributors and coding agents add features:

- **Pure, language-independent stored formats.** Content identifiers (CIDs),
  object envelopes, visible links, and stored codecs must stay free of I/O,
  clocks, randomness, and async runtimes, and verify byte-for-byte against
  language-neutral test vectors. Hosts never interpret application entity
  payloads ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
- **Runtime-neutral, deterministic host and simulator code.** Core host logic
  must run unchanged under the single-threaded deterministic simulator and on
  real networks — zero Tokio, Hyper, HTTP, or Tor types, and zero wall clocks,
  OS entropy, or randomized `HashMap` iteration
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
  [ADR 0005](./0005-deterministic-simulated-network.md)).
- **Strict separation of concerns across implementations and contracts.**
  Local storage (`LocalStore`) stays separate from peer networking
  (`PeerTransport`) so offline reads
  ([ADR 0001](./0001-decentralized-local-first-storage.md)) can never pass
  through a fake network seam
  ([ADR 0006](./0006-transport-independent-service-interfaces.md)). Concrete
  implementations (host logic, simulator engine, HTTP framing, Tor, disk
  storage) should compile and test against pure contracts without coupling to
  sibling implementations.
- **Fast core builds with isolated heavy integrations.** Shared HTTP/1.1
  framing sits outside core crates, while heavy optional dependencies —
  especially **Arti** (the Tor Project's pure-Rust Tor library plus bundled
  SQLite) and OS filesystem drivers — stay isolated so everyday core,
  simulator, and direct-HTTP builds stay fast
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
  [ADR 0006](./0006-transport-independent-service-interfaces.md)).

One single classification axis cannot express both concerns cleanly. A pure
four-kind taxonomy (`kit`, `contract`, `implementation`, `binary`) separates
contracts from implementations and composition roots, but leaves deterministic
implementations (`collective-host`, `collective-sim`) indistinguishable from
Tokio/HTTP adapters (`collective-http`) and heavy optional integrations
(`collective-tor`). Pairing architectural **`kind`** with execution
**`runtime`** captures both invariants orthogonally and lets `./tools/check`
enforce each boundary mechanically.

Without automated guardrails, Cargo's defaults erode those boundaries quickly.
One stray `use std::collections::HashMap`, one `[dev-dependencies]` edge to a
sibling implementation, or one workspace **feature unification** (Cargo
merging enabled features for a shared dependency across selected workspace
crates) can silently break seed repeatability or pull Tokio and Arti into core
builds.

## Two-axis crate architecture: `kind` and `runtime`

Every workspace member declares both fields under
`[package.metadata.collective]`:

```toml
[package.metadata.collective]
kind = "implementation"   # kit | contract | implementation | binary
runtime = "deterministic" # no_std | deterministic | io | isolated
```

### Axis 1: Architectural `kind` (workspace dependency matrix)

| `kind` | Responsibility | Allowed workspace dependencies | Cargo targets |
| --- | --- | --- | --- |
| **`kit`** | Reusable, domain-agnostic runtime-neutral primitives | None | Library only (`lib`) |
| **`contract`** | Shared domain types, pure stored formats, errors, deterministic domain calculations, and port traits | `contract`, `kit` *(storage and transport stay mutually independent)* | Library only (`lib`) |
| **`implementation`** | Concrete services, host orchestration, simulator engine, and runtime/storage/transport/OS adapters | `contract`, `kit` *(zero sibling `implementation` edges)* | Library only (`lib`) |
| **`binary`** | Executable startup, CLI/config parsing, composition-root wiring, and multi-implementation integration tests | `contract`, `kit`, `implementation` *(subject to `runtime` and binary rules)* | Binary only (`bin`) |

Kind enforcement invariants:

- **Uniform table scope, zero allowlists:** The matrix applies identically to
  `[dependencies]`, `[dev-dependencies]`, `[build-dependencies]`, and all
  `[target.'cfg(...)'.*dependencies]` tables. Temporary forbidden edges and
  dev-dependency bypasses are prohibited.
- **No sibling `implementation` edges:** When two implementations collaborate
  (such as `collective-sim` driving `collective-host`, or `collective-http`
  running over `collective-tor` streams), the seam is declared as a port trait
  in a `contract` crate and wired inside a `binary` composition root. Every
  `implementation` crate tests itself against lightweight contract doubles.
- **Strict target separation:** `binary` crates expose `bin` target(s) only
  (never `[lib]`), and `kit`/`contract`/`implementation` crates expose `lib`
  only (never `[[bin]]`). No crate may list a `binary` crate in any dependency
  table.
- **No catch-all contract crate:** Multiple narrow `contract` crates keep
  responsibilities crisp and prevent creating an obscure `collective-domain`
  or `collective-core` grab-bag. `collective-storage` and
  `collective-transport` may never depend on each other.
- **Single-source crate README:** Every workspace crate maintains
  `crates/<crate>/README.md` documenting its single responsibility, `kind`,
  `runtime`, and public boundary.

### Axis 2: Execution `runtime` (determinism, `#![no_std]`, and isolation)

| `runtime` | Meaning | Allowed workspace `runtime` deps | Forbidden dependencies & APIs | Automated checks in `./tools/check` and CI |
| --- | --- | --- | --- | --- |
| **`no_std`** | Pure stored formats and byte verification (`#![no_std]` + `alloc`) | `no_std` only | Any `std::*` in library code (`HashMap`, clocks, I/O, threads); `tokio`, `async-std`, `smol`, `hyper`, `http`, `reqwest`, `axum`, `arti-*`, `tor-*`, `fuser`, `rand`, `getrandom`, `rusqlite`; `unsafe` | `#![no_std]` check (`cargo check --no-default-features`), `unsafe_code = "forbid"`, strict `CLIPPY_CONF_DIR=.` (`--all-targets --all-features`), `tools/check-workspace-deps`, `spec/vectors/` conformance tests |
| **`deterministic`** | Runtime-neutral, seed-repeatable primitives, contracts, host logic, and simulator | `no_std`, `deterministic` | `tokio`, `async-std`, `smol`, `hyper`, `http`, `reqwest`, `axum`, `arti-*`, `tor-*`, `fuser`, `rusqlite`, `getrandom` (normal/build); `HashMap`/`HashSet`, `RandomState`, `Instant`/`SystemTime`, `thread::spawn`/`sleep`, `rand::rng`/`thread_rng`/`random`/`OsRng`/`StdRng`, `std::env::var`, `tokio::select!`; features `sim`/`tokio`/`tor`/`http`; `unsafe` | `unsafe_code = "forbid"`, strict `CLIPPY_CONF_DIR=.` (`--all-targets --all-features`), `tools/check-workspace-deps` (`cargo metadata` + per-crate `cargo tree --all-features`), separate-process identical-seed trace hash checks |
| **`io`** | Production I/O adapters and default binaries | `no_std`, `deterministic`, `io` *(binaries may opt into `isolated` via non-default features only)* | `arti-*`/`tor-*` and OS mount crates (`fuser`, etc.) except behind non-default `binary` features; `collective-cli` may never depend on `collective-sim`; `collective-sim-cli` may never depend on `io` or `isolated` `implementation` crates | `tools/check-workspace-deps`, edge `CLIPPY_CONF_DIR=tools/lints/edge`, `collective-http` duplex-stream conformance tests, `collective-parity` multi-process suite in CI |
| **`isolated`** | Heavy optional or OS-specific integrations excluded from `default-members` | `no_std`, `deterministic`, `io`, `isolated` *(still obeys `kind`: zero sibling `implementation` edges)* | Forbidden in `workspace.default-members`; `arti-*`/`tor-*` confined to `collective-tor`; OS mount crates (`fuser`, etc.) confined to `collective-mount`; any OS-FFI `unsafe` override requires explicit review | Excluded from `workspace.default-members`; validated by `tools/check-workspace-deps`; dedicated CI jobs run `cargo test -p <crate>` and `cargo check -p collective-cli --features tor` |

### Workspace dependency diagram

```text
BINARY (bin-only composition roots; zero crates depend on Binary)
  +--------------------+  +---------------------+  +--------------------+
  | collective-sim-cli |  | collective-parity   |  | collective-cli     |
  | (scenarios/scores; |  | (publish = false;   |  | (ships `collective`|
  |  deterministic     |  |  in-mem vs. process)|  |  host daemon + CLI)|
  |  impls only)       |  |  (sim + io impls)   |  |  (no sim; opt tor) |
  +---------+----------+  +----------+----------+  +---------+----------+
            |                        |                       |
            | [sim + host]           | [sim + host + io]     | [host + io +
            v                        v                       v  opt isolated]
IMPLEMENTATION (lib-only; ZERO sibling Implementation -> Implementation edges)
  [runtime: deterministic]       [runtime: io]             [runtime: isolated]
  +---------------------+  +------------------------+  +---------------------+
  | collective-sim      |  | collective-tokio       |  | collective-tor      |
  | (executor, net sim, |  | collective-storage-fs  |  | (Arti streams only; |
  |  crash store, trace)|  | collective-http        |  |  opt `tor` feature) |
  +---------------------+  | (HTTP/1.1 + TCP)       |  +---------------------+
  +---------------------+  +-----------+------------+  +---------------------+
  | collective-host     |              |               | collective-mount    |
  | (protocol, verify,  |              |               | (future OS FUSE /   |
  |  discovery, repair) |              |               |  FSKit / WinFsp)    |
  +----------+----------+              |               +----------+----------+
             |                         |                          |
             +------------+------------+--------------------------+
                          | (all Implementations depend ONLY on
                          v  Contract and Kit crates)
CONTRACT & KIT (lib-only; zero Tokio, Hyper, HTTP, Tor, OS I/O, or HashMap)
  +----------------------------------------------------------------------+
  | [contract, deterministic]                 [contract, deterministic]  |
  | +--------------------+   (no direct edge  +-----------------------+  |
  | | collective-storage |    in either       | collective-transport  |  |
  | | (LocalStore, mem   |    direction)      | (PeerTransport/Handler|  |
  | |  double, budgets)  |                    |  StreamDialer, router)|  |
  | +----+----------+----+                    +-----------+-----------+  |
  |      |          |                                     |              |
  |      |          +-----------------+   +---------------+              |
  |      |                            v   v                              |
  |      |                 +-------------------------+                   |
  |      |                 | collective-runtime      | [kit,             |
  |      |                 | (Clock, Rng, TaskGroup, |  deterministic]   |
  |      |                 |  bounded primitives)    |                   |
  |      |                 +-------------------------+                   |
  |      v                                                               |
  | +------------------------------------------------------------------+ |
  | | collective-object [contract, no_std] (#![no_std] + alloc)        | |
  | | (CIDs, object envelopes, visible links, raw-byte verification,   | |
  | |  canonical stored-object codecs)                                 | |
  | +------------------------------------------------------------------+ |
  +----------------------------------------------------------------------+
```

### Authoritative crate map

| Crate | `kind` | `runtime` | Target | Workspace dependencies | Single responsibility |
| --- | --- | --- | --- | --- | --- |
| `collective-runtime` | `kit` | `deterministic` | `lib` | None | Runtime-neutral execution primitives from [ADR 0005](./0005-deterministic-simulated-network.md): `Clock`, timers, `Rng`, per-host `TaskGroup`/cancellation, bounded FIFO channels/semaphores, deterministic biased `select` |
| `collective-object` | `contract` | `no_std` | `lib` | None | Content identifiers (`Cid`), immutable object envelopes, sorted visible links, raw-byte hash verification, canonical stored-object codecs ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md), [ADR 0003](./0003-storage-objects-and-application-entities.md), [ADR 0004](./0004-implementation-language-and-stored-formats.md)) |
| `collective-storage` | `contract` | `deterministic` | `lib` | `collective-object`, `collective-runtime` | `LocalStore` trait with `flush` barrier, `LocalStoreError`, capacity-budget math, pure link-graph shard completeness, lightweight in-memory test double (never imports `collective-transport`) |
| `collective-transport` | `contract` | `deterministic` | `lib` | `collective-runtime` | `PeerTransport`, `PeerHandler`, `BoxChunkStream`, `PeerId`, opaque endpoints, `CallOptions`/`StreamOptions`, `TransportError`, `TransportRouter`, runtime-neutral decorators, and runtime-neutral `StreamDialer`/`StreamListener` traits over `futures_io` async streams ([ADR 0006](./0006-transport-independent-service-interfaces.md)) |
| `collective-host` | `implementation` | `deterministic` | `lib` | `collective-object`, `collective-runtime`, `collective-storage`, `collective-transport` | Host protocol orchestration: typed peer facades, canonical peer wire codecs, mandatory raw-byte CID verification (`IntegrityMismatch`), publishing, reading, shard repair, discovery, placement, and local control service |
| `collective-sim` | `implementation` | `deterministic` | `lib` | `collective-object`, `collective-runtime`, `collective-storage`, `collective-transport` | Single-threaded `Future` executor, discrete-event clock and queue, per-host ChaCha20 sub-streams, crash-consistent durable/volatile simulated `LocalStore`, simulated links/NAT/Tor circuits/adversaries/lifecycles, and trace hashing — generic over host factories so changes to `collective-host` never recompile the simulator |
| `collective-tokio` | `implementation` | `io` | `lib` | `collective-runtime` | Production Tokio implementation of `collective-runtime` (`Clock`, OS-seeded `Rng`, structured `TaskGroup` cancellation, bounded primitives) |
| `collective-storage-fs` | `implementation` | `io` | `lib` | `collective-object`, `collective-runtime`, `collective-storage` | Disk object store and durable local metadata store implementing `LocalStore` with real `flush`/`fsync` semantics |
| `collective-http` | `implementation` | `io` | `lib` | `collective-runtime`, `collective-transport` | Shared HTTP/1.1 client (`HttpPeerTransport<D>`) and server (`serve_connection`) over any `StreamDialer`/`StreamListener`, direct TCP dialer/listener, and in-memory duplex-stream conformance tests |
| `collective-tor` *(optional)* | `implementation` | `isolated` | `lib` | `collective-runtime`, `collective-transport` | Arti `TorClient` bootstrapping, hardened local Tor state/cache dirs, v3 onion services, and `.onion` `StreamDialer`/`StreamListener` over Arti `DataStream`s — zero Hyper or `collective-http` dependency |
| `collective-mount` *(future)* | `implementation` | `isolated` | `lib` | `collective-object`, `collective-runtime`, `collective-storage` *(plus future edition-reader contract)* | Operating-system filesystem mount integrations (Linux FUSE, macOS FSKit bridge, Windows WinFsp/ProjFS) |
| `collective-cli` | `binary` | `io` | `bin` | `contract`/`kit` + `collective-host`, `collective-tokio`, `collective-storage-fs`, `collective-http` *(opt non-default `tor` → `collective-tor`; no `collective-sim`)* | Ships the single user-facing `collective` executable ([ADR 0004](./0004-implementation-language-and-stored-formats.md)): runs **both** standalone host/daemon mode (for example, `collective serve`) and local CLI commands, wiring `collective-host` with production adapters and plugging `collective-tor` streams into `collective-http` when `--features tor` is enabled |
| `collective-sim-cli` | `binary` | `io` | `bin` | `contract`/`kit` + `collective-host`, `collective-sim` *(no `io`/`isolated` `implementation`s)* | Scenario and scorecard runner ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)): loads `scenarios/`, wires `collective-host` into `collective-sim`, records wall-clock run duration, and compares `scorecard/` outputs |
| `collective-parity` *(test harness)* | `binary` (`publish = false`) | `io` | `bin` | `contract`/`kit` + `collective-host`, `collective-sim`, `collective-tokio`, `collective-storage-fs`, `collective-http` | Runs identical [ADR 0005](./0005-deterministic-simulated-network.md) scenarios in-memory (`collective-sim` + `collective-host`) and across standalone `collective` processes (invoked via `COLLECTIVE_BIN`, never by depending on `collective-cli`) |

Future application entity schemas (books, directories, snapshots) will join as
a separate `contract` crate above `collective-object` so storage hosts stay
decoupled from application entity formats
([ADR 0003](./0003-storage-objects-and-application-entities.md)).

### Why one `collective` binary covers standalone hosts and CLI today

[ADR 0004](./0004-implementation-language-and-stored-formats.md) commits to
single-binary installation for small branch libraries running on modest Linux,
macOS, and Windows machines. Under the four-kind model, `collective-host`
(`implementation`) is strictly `lib`-only, and `collective-cli` (`binary`,
emitting the `collective` executable) is the single shipped composition root
covering both long-running standalone host/daemon subcommands and local
offline/online CLI commands. Because `collective-cli` is a thin composition
root over `collective-host`, adding a dedicated headless server binary later
(such as `collective-daemon`) requires no library refactoring if server-only
packaging ever warrants it.

## Cargo feature hygiene and mechanical enforcement

### Five rules for Cargo features and dependency tables

1. **No upward or sibling edges in any dependency table.** `[dependencies]`,
   `[dev-dependencies]`, `[build-dependencies]`, and target-specific tables
   all obey both the `kind` and `runtime` matrices with zero allowlists.
   Multi-implementation tests live in `binary` crate `tests/` directories
   (`collective-cli/tests/`, `collective-sim-cli/tests/`,
   `collective-parity/tests/`), never via sibling `[dev-dependencies]`.
2. **No runtime, transport, or simulator features on `no_std`/`deterministic`
   crates.** Core and format crates never expose `sim`, `tokio`, `http`, or
   `tor` features, preserving
   [ADR 0005](./0005-deterministic-simulated-network.md)'s rule that host code
   never branches on `#[cfg(feature = "sim")]`. Any optional feature on a
   `no_std` or `deterministic` crate must still pass every runtime ban under
   `--all-features`.
3. **Minimal dependency defaults (`default-features = false`).** Shared
   third-party crates declared in `[workspace.dependencies]` disable default
   features whenever defaults would pull `std`, OS entropy (`getrandom`), wall
   clocks, or randomized hashers, opting into only the exact features each
   crate permits.
4. **Isolated `default-members` for `runtime = "isolated"` crates.** Heavy
   optional integrations (`collective-tor`, `collective-mount`) stay in
   `workspace.members` (sharing `Cargo.lock`, workspace lints, and metadata
   policy checks) while staying out of `workspace.default-members`. Everyday
   `cargo check`, `cargo test`, and local `./tools/check` never build Arti,
   bundled SQLite, or OS filesystem drivers.
5. **Process-edge feature wiring only.** Optional `isolated` adapters are
   wired only via non-default features on `collective-cli` (for example,
   `tor = ["dep:collective-tor"]`).

### How `./tools/check` and CI enforce the rules mechanically

Collective combines four complementary automated checks rather than relying on
one tool or on manual code review:

1. **Compiler-enforced `#![no_std]` on `runtime = "no_std"` crates.**
   `collective-object` declares `#![no_std]` and `extern crate alloc;`
   unconditionally in `src/lib.rs` and is verified with `cargo check --locked
   -p collective-object --no-default-features`. Even newly added `std` APIs
   cannot enter pure format code.
2. **Workspace lints and runtime-scoped Clippy configs.** The root
   `Cargo.toml` defines `[workspace.lints.rust]` (`unsafe_code = "forbid"`,
   `unused_must_use = "deny"`) and `[workspace.lints.clippy]`
   (`disallowed_types = "deny"`, `disallowed_methods = "deny"`,
   `disallowed_macros = "deny"`). The repository root holds the **strict**
   `clippy.toml` banning `HashMap`, `HashSet`, `RandomState`, `Instant`,
   `SystemTime`, `thread::spawn`, `thread::sleep`, `rand::rng`/`thread_rng`/
   `random`/`OsRng`/`StdRng`, `std::env::var`, and `tokio::select!`, so editor
   diagnostics default to strict determinism everywhere. `./tools/check` runs
   Clippy in two passes selected by each crate's `runtime` metadata:
   - **Strict pass (`no_std` and `deterministic` crates):**
     `CLIPPY_CONF_DIR=. cargo clippy --locked --all-targets --all-features
     -p <no_std & deterministic crates> -- -D warnings`.
   - **Edge pass (default `io` crates):**
     `CLIPPY_CONF_DIR=tools/lints/edge cargo clippy --locked --all-targets
     -p <default io crates> -- -D warnings`, where
     `tools/lints/edge/clippy.toml` permits OS I/O, clocks, and Tokio at the
     process edge.
3. **Workspace policy checker (`tools/check-workspace-deps`).** Runs fast,
   before compilation or tests, using two Cargo metadata passes plus per-crate
   `cargo tree`:
   - **Fast workspace-graph pass (`cargo metadata --no-deps --format-version
     1`):** Validates every workspace member's `[package.metadata.collective]`
     `kind` and `runtime`, `[lints] workspace = true`, strict target rules
     (`binary` = `bin` only; non-`binary` = `lib` only), per-crate
     `crates/<crate>/README.md` presence, absence of local `clippy.toml` or
     `unsafe_code` overrides in `no_std`/`deterministic` crates, and every
     workspace dependency matched by `realpath` directory (immune to Cargo
     renames or same-named registry packages) across normal, dev, build, and
     target-specific tables — including `collective-storage` /
     `collective-transport` mutual independence and binary isolation rules.
   - **Resolved external-crate & feature-hygiene pass (`cargo metadata
     --format-version 1 --locked` + per-crate `cargo tree --locked -p <crate>
     --all-features --edges normal,build`):** Enforces transitive
     external-crate bans per `runtime` tier under both workspace metadata and
     isolated per-crate `--all-features` resolution (preventing workspace
     feature unification from hiding a leak or creating false positives).
     Verifies `runtime = "isolated"` crates stay out of
     `workspace.default-members` and `collective-cli`'s `tor` feature is not
     enabled by default. On failure, prints `cargo tree -p <crate> -i <dep>`
     showing the exact offending dependency chain.
4. **Runtime determinism and conformance checks.** `./tools/check` runs
   Markdown linting (`markdownlint-cli2`), formatting (`cargo fmt --all --
   --check`), `spec/vectors/` byte-conformance tests, `collective-http`
   in-memory duplex-stream tests, and separate-process duplicate-seed trace
   hash checks ([ADR 0005](./0005-deterministic-simulated-network.md)).
   Dedicated CI jobs run `collective-tor`, `collective-cli --features tor`,
   `collective-parity` multi-process parity suites (building `collective` and
   passing `COLLECTIVE_BIN`), and `spec/verifiers/` second-language
   conformance checks. Once third-party dependencies grow, `cargo deny` can
   join as an optional CI job for license and security advisory auditing while
   `tools/check-workspace-deps` remains the primary architectural enforcer.

## Criteria for adding a new crate vs. keeping an internal module

Every crate in `crates/` must obey two invariants:

1. **Single responsibility and plain naming.** You must be able to state what
   the crate owns — and its single reason to change — in one sentence,
   documented in `crates/<crate>/README.md`. Catch-all names
   (`collective-domain`, `collective-core`, `collective-common`,
   `collective-shared`, `collective-types`, `collective-util`) are forbidden
   because they hide boundaries and turn into slow-recompiling grab-bags that
   every other crate depends on.
2. **Start as a module.** New functionality begins as an internal Rust module
   (`mod`) inside the existing crate that owns that responsibility, using
   `pub(crate)` visibility for encapsulation.

**Extract a new crate only when at least one hard boundary applies:**

- **Dependency or runtime isolation:** the code requires a heavy,
  platform-specific, or runtime-coupled dependency (Tokio, Hyper, Arti, SQLite
  or a local DB, OS filesystem drivers, or a C library — including any future
  codec needing C bindings) that callers of the existing crate must not build
  or transitively depend on.
- **Different `kind`, `runtime`, or `unsafe` policy:** the code crosses from
  `contract` to `implementation`, needs `#![no_std]` + `alloc`, or must
  isolate unavoidable `unsafe` OS FFI away from `#[forbid(unsafe_code)]`
  crates.
- **Distinct consumer fan-in:** two or more independent crates need a contract
  or primitive without pulling in unrelated peers — for example,
  `collective-http` and `collective-tor` share `collective-transport` without
  pulling in `collective-host`, and future application readers share
  `collective-object` without coupling storage hosts to entity schemas.
- **Independent binary or verification harness:** the code produces its own
  `bin`-only executable (`collective-cli`, `collective-sim-cli`,
  `collective-parity`).

**Keep code as an internal module when:**

- it is a helper, decorator, or subcomponent of a crate's own responsibility
  (for example, retry, metrics, and rate-limit decorators stay modules inside
  `collective-transport`; discovery, placement, repair, and peer wire codecs
  stay modules inside `collective-host`);
- a module simply grew large (split files and submodules, not crates); or
- pluggability is merely speculative (wait until a second real consumer or a
  heavy external dependency actually arrives).

## Repository layout for non-crate assets and cross-crate tests

Non-crate specifications, simulation inputs, and governance files live outside
`crates/` so they stay language-neutral, keep production binaries free of test
fixtures, and avoid workspace dependency cycles:

```text
collective/
├── Cargo.toml                  # Workspace members, default-members, deps, lints
├── Cargo.lock                  # Committed lockfile for reproducible CI builds
├── clippy.toml                 # Workspace default: strict determinism bans
├── crates/                     # Rust crates (each has Cargo.toml + README.md)
│   ├── collective-runtime/     # kit, deterministic: Clock, Rng, tasks, sync
│   ├── collective-object/      # contract, no_std: CIDs, envelopes, links, codecs
│   ├── collective-storage/     # contract, deterministic: LocalStore, budgets
│   ├── collective-transport/   # contract, deterministic: PeerTransport, dialer
│   ├── collective-host/        # implementation, deterministic: host protocol
│   ├── collective-sim/         # implementation, deterministic: executor & net
│   ├── collective-tokio/       # implementation, io: Tokio runtime adapter
│   ├── collective-storage-fs/  # implementation, io: disk & durable DB store
│   ├── collective-http/        # implementation, io: HTTP/1.1 + TCP + duplex
│   ├── collective-tor/         # implementation, isolated: Arti streams
│   ├── collective-cli/         # binary, io: `collective` host daemon & CLI
│   ├── collective-sim-cli/     # binary, io: scenario & scorecard runner CLI
│   └── collective-parity/      # binary, io (publish = false): parity suite
├── spec/                       # Language-neutral format artifacts (ADR 0004)
│   ├── formats/                # Published byte-level format specifications
│   ├── vectors/                # Raw binary fixtures + structured hex vectors
│   └── verifiers/              # Independent second-language verifiers
├── scenarios/                  # Simulation configs & profiles (ADR 0005)
│   ├── profiles/               # Broadband, fiber, mobile, NAT, Tor, churn data
│   ├── smoke/                  # Fast pull-request smoke scenarios
│   ├── full/                   # Full ADR evaluation scenarios
│   └── holdout/                # Holdout scenarios excluded from daily tuning
├── scorecard/                  # Thresholds, baselines & records (ADR 0008)
│   ├── thresholds.json         # Active stage, targets, floors & bounds
│   ├── baselines/              # Authoritative smoke, full & holdout baselines
│   └── records/                # Accepted ADR snapshots & real-machine reports
├── docs/                       # ADRs and subsystem design docs
└── tools/                      # Local & CI checks and lint/graph configs
    ├── check                   # Entry point run locally and in dev-container CI
    ├── check-workspace-deps    # cargo metadata + cargo tree policy enforcer
    └── lints/
        └── edge/
            └── clippy.toml     # Edge-layer Clippy overrides for io/isolated
```

- **Format specifications and test vectors (`spec/`):** Reading fixtures from
  `spec/vectors/` inside `collective-object` integration tests keeps test
  bytes out of library builds and production binaries, while letting an
  independent Python or Go verifier under `spec/verifiers/` consume the exact
  same specifications and fixtures without touching `crates/`.
- **Simulation scenarios and scorecard governance (`scenarios/` and
  `scorecard/`):** Versioned network profiles and scenario definitions live in
  plain config files under `scenarios/` loaded by `collective-sim-cli`, while
  committed scorecard thresholds, baselines, and comparison snapshots live
  under `scorecard/` ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)),
  keeping both out of `collective-cli`.
- **Where tests live:**
  - Single-crate unit and adapter tests live inside each `implementation`
    crate using lightweight contract doubles (`collective-http/tests/` hosts
    the in-memory duplex-stream HTTP conformance suite using only
    `collective-runtime`, `collective-transport`, and `tokio::io::duplex`).
  - Multi-implementation composition tests live in `binary` crate `tests/`
    directories (`collective-sim-cli/tests/` for simulated host integration
    and duplicate-seed trace checks; `collective-cli/tests/` for production
    wiring; `collective-parity/tests/` for in-memory-vs.-standalone parity,
    spawning `COLLECTIVE_BIN` so no crate depends on a `binary` crate).

## Walkthrough scenarios

### Scenario 1: Accidental determinism or runtime leak in a format or core crate

Suppose a contributor or coding agent implements a new peer-tracking table or
timeout helper and accidentally introduces a violation:

1. **Adding `std::collections::HashMap` or `std::time::Instant::now()` to
   `collective-object` (`contract`, `no_std`):**
   - Running `./tools/check` executes `cargo check --locked -p
     collective-object --no-default-features` first. Because
     `collective-object` is `#![no_std]` with `alloc`, the Rust compiler
     rejects `std::collections::HashMap` and `std::time::Instant` immediately
     before Clippy or tests even run.
2. **Adding `std::collections::HashMap` or `std::time::Instant::now()` to
   `collective-host` (`implementation`, `deterministic`):**
   - Running `./tools/check` selects `collective-host` for the strict Clippy
     pass (`CLIPPY_CONF_DIR=. cargo clippy --locked --all-targets
     --all-features -p collective-host -- -D warnings`). Clippy fails
     immediately with `clippy::disallowed_types` or
     `clippy::disallowed_methods`, directing the author to `BTreeMap` or
     `collective_runtime::Clock`. Even inside a unit test in
     `collective-host`, `--all-targets` catches it.
   - As defense in depth, if a subtle source of non-determinism not covered by
     a Clippy type ban slips in, `./tools/check`'s separate-process
     duplicate-seed simulation test in `collective-sim-cli` catches the
     diverging trace hash.
3. **Adding `tokio` (or a sibling crate like `collective-sim`) to
   `collective-host` — directly, in `[dev-dependencies]`, or behind a Cargo
   feature such as `features = ["tokio"]`:**
   - `./tools/check` runs `tools/check-workspace-deps` *before* compiling
     tests. The `cargo metadata --no-deps` pass immediately rejects any
     sibling `implementation` edge (`collective-host -> collective-sim`), and
     the resolved `cargo metadata` + per-crate `cargo tree --all-features`
     pass rejects `tokio` in `runtime = "deterministic"` across normal, dev,
     build, and target-specific tables (plus the forbidden `tokio` feature
     name), printing `cargo tree -p collective-host -i tokio` without waiting
     to compile Tokio.

### Scenario 2: Adding Tor (`Arti`) support later

Months after the initial simulated network and direct-HTTP parity suite are
running, the team adds embedded Tor support using Arti
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)):

1. **Isolated crate creation.** Contributors add `crates/collective-tor/`
   marked `kind = "implementation"` and `runtime = "isolated"`, with
   `crates/collective-tor/README.md`, depending only on `collective-runtime`
   (`kit`), `collective-transport` (`contract`), and Arti crates. It
   implements `collective_transport::StreamDialer` and `StreamListener` over
   Arti `DataStream`s — with **zero dependency on `collective-http` or
   Hyper**.
2. **Process-edge composition.** `crates/collective-cli/Cargo.toml`
   (`kind = "binary"`) adds `collective-tor` behind a non-default `tor`
   feature (`tor = ["dep:collective-tor"]`). At startup, when enabled,
   `collective-cli` constructs `HttpPeerTransport::new(tor_dialer)`, forwards
   `tor_listener` streams into `collective_http::serve_connection`, and
   registers the transport in `TransportRouter`.
3. **Why core, simulator, and direct-HTTP builds stay fast and isolated.**
   - `collective-tor` is listed in `workspace.members` but **omitted from
     `workspace.default-members`**. Everyday `cargo check`, `cargo test`, and
     local `./tools/check` never build or recompile Arti or its bundled SQLite
     cache.
   - Because neither `collective-http` nor `collective-tor` depends on the
     other, iterating on HTTP/1.1 framing never recompiles Arti, and iterating
     on Tor circuit management never recompiles Hyper or `collective-http`.
   - `no_std`, `deterministic`, and `collective-sim-cli` crates compile zero
     Tor crates and require zero code edits.
4. **What catches an accidental leak.** If anyone accidentally adds
   `collective-tor` or `arti-client` to `collective-http`, `collective-host`,
   or `collective-sim` — or adds `collective-tor` to
   `workspace.default-members` or makes `tor` a default feature of
   `collective-cli` — `tools/check-workspace-deps` fails `./tools/check` and
   CI immediately (both via the zero-sibling-`implementation` rule and via
   `runtime` bans), printing the exact offending crate/feature and
   `cargo tree` path. A dedicated CI job continuously verifies `cargo test
   --locked -p collective-tor` and `cargo check --locked -p collective-cli
   --features tor`.

## Alternatives considered and costs accepted

| Workspace option | Strengths | Weaknesses |
| --- | --- | --- |
| **Monolith or two-crate split** (e.g., catch-all `collective-domain` + binary/sim) | Minimal `Cargo.toml` boilerplate; trivial internal refactors | Cannot prevent local storage from importing networking or adapters from coupling to host internals; relies on fragile Cargo features subject to feature unification; vague grab-bag naming blurs responsibility and slows incremental builds |
| **Fine-grained micro-crate sprawl** (dozens of crates upfront for every filter, codec stage, storage backend, or decorator) | Maximum compile-time isolation from day one | Heavy `Cargo.toml` and CI boilerplate; high refactor friction while APIs stabilize; Rust orphan-rule friction; steep navigation overhead for contributors and coding agents |
| **Four-kind taxonomy alone (`kind` without `runtime`)** | Clean separation of contracts, implementations, and binary composition roots; zero sibling implementation edges | Cannot distinguish `#![no_std]` formats, deterministic core/sim implementations, standard Tokio adapters, and isolated Arti/OS-mount adapters for Clippy, external-crate bans, or `default-members` |
| **Layered hierarchy allowing sibling `implementation` edges** (for example, `collective-sim -> collective-host` and `collective-tor -> collective-http`) | Slightly fewer contract traits (`StreamDialer` stays internal to `collective-http`) | Couples simulator compilation to host orchestration edits and couples Tor builds to HTTP framing edits; weakens testability of each implementation in isolation against contract doubles |
| **Two-axis `kind` + `runtime` single-responsibility topology (chosen)** | Clean SRP naming with zero vague catch-alls and zero micro-crate sprawl; zero sibling implementation edges; orthogonal enforcement of dependency shape, `#![no_std]`, determinism, and Tor isolation | Requires maintaining `tools/check-workspace-deps`, dual Clippy configs, per-crate `README.md` files, and a small `StreamDialer`/`StreamListener` contract seam in `collective-transport` |

We also compared dependency-enforcement tools:

- **`cargo deny` alone** excels at workspace-wide license, advisory, and
  duplicate-version auditing, but expresses per-`runtime` conditional bans
  (allowing `tokio` and `arti-client` in `io`/`isolated` while forbidding them
  in `no_std`/`deterministic`) awkwardly and adds an external binary to
  maintain in the dev container.
- **`cargo tree` alone** gives the clearest human-readable dependency path on
  failure, but parsing its text output across Cargo upgrades is brittle.
- **`cargo metadata` + per-crate `cargo tree` (chosen)** ships with Cargo
  itself, validates `kind`, `runtime`, targets, and realpath-matched workspace
  edges in milliseconds before compilation (`--no-deps`), enforces transitive
  external bans and feature hygiene cleanly, and calls `cargo tree -i` only to
  format failure diagnostics.

**Costs we accept:**

- Maintaining `tools/check-workspace-deps`, root strict `clippy.toml`,
  `tools/lints/edge/clippy.toml`, and per-crate `README.md` files alongside
  `./tools/check` and the dev container.
- Keeping a thin runtime-neutral `StreamDialer`/`StreamListener` trait (using
  `futures_io::AsyncRead + AsyncWrite`, with `tokio_util::compat` bridging in
  `collective-http`) inside `collective-transport` so `collective-tor` and
  `collective-http` never depend on each other, and wiring `collective-host`
  into `collective-sim` at `collective-sim-cli` / `collective-parity`.
- Hosting multi-implementation integration tests in `binary` crate `tests/`
  directories and running parity tests via `COLLECTIVE_BIN` rather than
  allowing sibling or binary `[dev-dependencies]`.
- Building `runtime = "isolated"` crates (`collective-tor`,
  `collective-mount`) explicitly or in dedicated CI jobs because they sit
  outside `workspace.default-members`.

**Compatibility impact.** Stored immutable editions depend only on published
byte specifications under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), never on
Cargo crate boundaries. Splitting, merging, or renaming crates later never
invalidates stored objects or citations.

**Revisit this decision if:**

- Maintaining `tools/check-workspace-deps` or dual Clippy configs becomes
  brittle across Rust/Cargo releases and a mature workspace-native tool
  replaces it cleanly;
- Keeping `collective-sim` decoupled from `collective-host` or
  `collective-tor` decoupled from `collective-http` creates excessive trait
  boilerplate that outweighs independent compilation and contract-double
  testing; or
- Headless server deployments require a stripped standalone host executable
  separate from `collective-cli`, warranting a dedicated `collective-daemon`
  `binary` crate over `collective-host`.
