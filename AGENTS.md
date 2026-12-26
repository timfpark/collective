# Working on Collective

Start with the [project goals](./README.md). They describe intended outcomes,
not guarantees about the current implementation.

- Before changing a subsystem, consult the [decision index](./docs/adrs/README.md)
  and read the relevant decision summaries and amendments.
- Read the scoped `AGENTS.md` guide for the directory you are editing (for a
  Rust crate, read `crates/<crate>/AGENTS.md`, `crates/<crate>/README.md`, and
  relevant breadcrumbs under `crates/<crate>/docs/`).
- Run [`./tools/check`](./tools/check) before committing.

## Repository map

| Path | Entrypoint | Scoped guide | Purpose |
| --- | --- | --- | --- |
| `crates/` | [`Cargo.toml`](./Cargo.toml), `crates/<crate>/README.md`, `crates/<crate>/docs/` | [`crates/AGENTS.md`](./crates/AGENTS.md), `crates/<crate>/AGENTS.md` | Rust workspace crates (`kit`, `contract`, `implementation`, `binary`) |
| `spec/` | [`spec/README.md`](./spec/README.md) | [`spec/AGENTS.md`](./spec/AGENTS.md) | Language-neutral stored-format byte specs and test vectors |
| `scenarios/` | [`scenarios/README.md`](./scenarios/README.md) | [`scenarios/AGENTS.md`](./scenarios/AGENTS.md) | Versioned deterministic simulation manifests and calibrated link profiles |
| `scorecard/` | [`scorecard/README.md`](./scorecard/README.md) | [`scorecard/AGENTS.md`](./scorecard/AGENTS.md) | Eight-dimension scorecard thresholds, locked baselines, and ADR records |
| `docs/adrs/` | [`docs/adrs/README.md`](./docs/adrs/README.md) | [`docs/AGENTS.md`](./docs/AGENTS.md), [`docs/adrs/AGENTS.md`](./docs/adrs/AGENTS.md) | Architecture decision records and cross-crate documentation |
| `tools/` | [`tools/check`](./tools/check), [`tools/check-workspace-deps`](./tools/check-workspace-deps) | — | Workspace policy checks, dual-pass Clippy edge config, and self-tests |

## Workspace crates

| Crate | `kind` | `runtime` | Responsibility |
| --- | --- | --- | --- |
| [`collective-runtime`](./crates/collective-runtime/README.md) | `kit` | `deterministic` | Runtime-neutral clock, ChaCha20 RNG, cancellation/task groups, FIFO channels/semaphores, and biased `select` |
| [`collective-object`](./crates/collective-object/README.md) | `contract` | `no_std` | `#![no_std]` `Cid`, `ObjectEnvelope`, `PayloadCodecHeader`, `ObjectRef`/`ObjectKey`/`AccessEnvelope`, wire codec, and six-step pipeline |
| [`collective-fs`](./crates/collective-fs/README.md) | `contract` | `deterministic` | Application schema identity, draft namespaced entity codecs and required child checks above `collective-object` |
| [`collective-storage`](./crates/collective-storage/README.md) | `contract` | `deterministic` | `LocalStore` trait, error model, exact capacity-budget math, visible-link completeness evaluator, and `MemoryLocalStore` double |
| [`collective-transport`](./crates/collective-transport/README.md) | `contract` | `deterministic` | `PeerTransport`/`PeerHandler` traits, `TransportError`, chunked streams, `TransportRouter`, byte-stream seams, and `LoopbackPeerTransport` |
| [`collective-host`](./crates/collective-host/README.md) | `implementation` | `deterministic` | Schema-agnostic `Host` orchestration, peer wire codecs, CID-verified `PeerClient`/`HostPeerHandler`, Merkle DAG edits/commits/GC, and naive replication |
| [`collective-http`](./crates/collective-http/README.md) | `implementation` | `io` | Bounded HTTP/1.1 peer requests over accepted byte streams with an injected `PeerHandler` |
| [`collective-sim`](./crates/collective-sim/README.md) | `implementation` | `deterministic` | Single-threaded discrete-event executor, virtual clock, per-host ChaCha20 RNG, crash-consistent `SimLocalStore`, direct/Tor `SimPeerTransport`, and trace fingerprints |
| [`collective-tokio`](./crates/collective-tokio/README.md) | `implementation` | `io` | Standalone host adapter for monotonic time, OS-seeded random streams, and Tokio-backed task groups |
| [`collective-cli`](./crates/collective-cli/README.md) | `binary` | `io` | Experimental `collective` executable: local help, version, and command diagnostics |
| [`collective-sim-cli`](./crates/collective-sim-cli/README.md) | `binary` | `io` | Composition root wiring `collective-host` into `collective-sim`, Stage 1 library fixture, scenario runner, and ADR 0008 scorecard comparator |

## Key architectural invariants

- **Workspace boundaries ([ADR 0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md)):**
  Every crate declares `kind` × `runtime` under `[package.metadata.collective]`.
  `implementation` crates depend only on `contract` and `kit` crates (**zero
  sibling `implementation` edges**), and `collective-storage` and
  `collective-transport` stay mutually independent across all dependency
  tables. Start new functionality as an internal module before splitting a
  crate. Keep single-crate tests on contract doubles (`MemoryLocalStore`,
  `LoopbackPeerTransport`); put multi-implementation integration tests and
  workload fixtures in `binary` crates (`collective-sim-cli`).
- **Blind-host, schema-agnostic boundary ([ADR 0003](./docs/adrs/0003-storage-objects-and-application-entities.md), [ADR 0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)):**
  Host, storage, and transport boundaries accept only bare `Cid` values and
  visible `links` — never `ObjectKey`, `ObjectRef`, or application entity
  schemas. Verify raw object bytes against their `Cid` before parsing.
- **Strict determinism in core crates ([ADR 0005](./docs/adrs/0005-deterministic-simulated-network.md), [ADR 0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md)):**
  `no_std` and `deterministic` crates lint against strict root
  [`clippy.toml`](./clippy.toml) banning `HashMap`/`HashSet`, `RandomState`,
  `Instant`/`SystemTime`, ambient `rand` RNGs, `std::thread`, `std::env`, and
  `tokio::select!`. Edge `io`/`isolated` crates use
  [`tools/lints/edge/clippy.toml`](./tools/lints/edge/clippy.toml).
- **Authoritative formats and scorecard discipline ([ADR 0004](./docs/adrs/0004-implementation-language-and-stored-formats.md), [ADR 0008](./docs/adrs/0008-scorecard-for-evaluating-changes.md), [ADR 0009](./docs/adrs/0009-self-describing-cids-and-composable-codecs.md)):**
  Byte specs under `spec/formats/` govern Rust codecs (draft `0x80..=0xFE` IDs
  never promote to durable). Never mutate `scorecard/baselines/` or edit
  scenarios/profiles inside protocol PRs.

## Subsystem to ADR lookup

| Subsystem | Crates / directories | Key ADRs |
| --- | --- | --- |
| Stored formats, CIDs, codecs & access control | `collective-object`, `spec/` | [0002](./docs/adrs/0002-immutable-content-addressed-merkle-dags.md), [0003](./docs/adrs/0003-storage-objects-and-application-entities.md), [0004](./docs/adrs/0004-implementation-language-and-stored-formats.md), [0009](./docs/adrs/0009-self-describing-cids-and-composable-codecs.md), [0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md) |
| Application schemas & read-only filesystem | `collective-fs`, `spec/` | [0003](./docs/adrs/0003-storage-objects-and-application-entities.md), [0009](./docs/adrs/0009-self-describing-cids-and-composable-codecs.md), [0016](./docs/adrs/0016-application-entity-schemas.md), [0018](./docs/adrs/0018-read-only-filesystem.md) |
| Local-first storage, budgets & retention | `collective-storage`, `collective-host` | [0001](./docs/adrs/0001-decentralized-local-first-storage.md), [0002](./docs/adrs/0002-immutable-content-addressed-merkle-dags.md), [0003](./docs/adrs/0003-storage-objects-and-application-entities.md), [0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md), [0012](./docs/adrs/0012-threat-model-and-privacy-goals.md), [0013](./docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md) |
| Networking, transport & privacy | `collective-transport`, `collective-host`, `collective-http` | [0006](./docs/adrs/0006-transport-independent-service-interfaces.md), [0009](./docs/adrs/0009-self-describing-cids-and-composable-codecs.md), [0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md), [0012](./docs/adrs/0012-threat-model-and-privacy-goals.md) |
| Versioning & Merkle DAG edits | `collective-host`, `collective-object` | [0001](./docs/adrs/0001-decentralized-local-first-storage.md), [0002](./docs/adrs/0002-immutable-content-addressed-merkle-dags.md), [0003](./docs/adrs/0003-storage-objects-and-application-entities.md), [0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md), [0013](./docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md) |
| Standalone runtime | `collective-runtime`, `collective-tokio` | [0005](./docs/adrs/0005-deterministic-simulated-network.md), [0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md) |
| Deterministic simulation & scorecard | `collective-runtime`, `collective-sim`, `collective-sim-cli`, `scenarios/`, `scorecard/` | [0005](./docs/adrs/0005-deterministic-simulated-network.md), [0006](./docs/adrs/0006-transport-independent-service-interfaces.md), [0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md), [0008](./docs/adrs/0008-scorecard-for-evaluating-changes.md), [0012](./docs/adrs/0012-threat-model-and-privacy-goals.md) |
| User workflows & filesystem UX | `collective-cli`, `collective-host` (future `collective-mount`) | [0001](./docs/adrs/0001-decentralized-local-first-storage.md), [0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md), [0010](./docs/adrs/0010-read-access-control-key-distribution-and-revocation.md), [0011](./docs/adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md), [0012](./docs/adrs/0012-threat-model-and-privacy-goals.md), [0013](./docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md), [0019](./docs/adrs/0019-cli-sessions-and-hosting-consent.md) |
| Workspace layout & tooling | `Cargo.toml`, `tools/` | [0004](./docs/adrs/0004-implementation-language-and-stored-formats.md), [0007](./docs/adrs/0007-workspace-layout-and-dependency-rules.md) |

## Verification commands

Run targeted checks while iterating, and always run `./tools/check` before
committing:

```sh
./tools/check-workspace-deps                       # Workspace policy rules
cargo test --locked -p <crate>                     # Single-crate tests
cargo run --locked -p collective-sim-cli -- smoke  # Stage 1 PR smoke suite
node --test tools/tests/*.test.js                  # Tooling self-tests
./tools/check                                      # Mandatory full validation
```

## Fabrica

Run `tools/check` (configured in `.fabrica/config.yml`) before committing.
Leave changes to `merge.require_human_paths` for human review.

### Execution mode

- **Fabrica-managed stages:** Follow the active stage prompt and output
  contract. Never push, open PRs, or mutate GitHub directly; the outer runner
  owns claims, PRs, and Backlog updates.
- **Interactive contributors and interactive agents:** Work on a feature branch
  and follow the Backlog protocol below when triaging or queuing issues.

### Backlog protocol (interactive only)

1. Locate the pinned Backlog Issue via the `fabrica:backlog` label (currently
   `#14`).
2. Before queuing a work item, confirm that a human has approved its scope,
   acceptance criteria, and priority. Only then remove `needs-triage` and
   queue it. Keep untriaged or follow-up work labeled `needs-triage` and
   out of the prioritized table.
3. Guard **every** Backlog Issue edit with the atomic
   `refs/fabrica/locks/backlog` lease using `fabrica backlog lock`:
   - Acquire with `fabrica backlog lock acquire --purpose groom --issue <n>`
     (or wrap a script with
     `fabrica backlog lock exec --purpose groom -- <cmd>`).
   - Re-read the Backlog Issue body under the lock.
   - Insert or patch only the intended rows in priority order using these
     columns. Leave `Owner` blank on newly queued rows so Issue Agents can
     claim them; preserve existing ownership when patching rows:

     | # | Work item | Subsystems | Owner | Outcome | Prerequisite |
     | --- | --- | --- | --- | --- | --- |
     | 42 | #42 Example title | docs | | Ready for implementation | None |

   - Run `fabrica backlog lock verify --sha "$lock_sha"` immediately before
     writing; abort without writing if verification fails.
   - Re-read the issue after writing to confirm the table is intact.
   - Always run `fabrica backlog lock release --sha "$lock_sha"` afterward
     (even on error).
4. If you added `#<prereq>` entries, run
   `fabrica backlog sync-dependencies --apply` to mirror them as native GitHub
   `blocked_by` links.
