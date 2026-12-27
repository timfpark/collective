# Workspace crates

Each [workspace member](../Cargo.toml) declares a `kind` (which crates it
may depend on) and a `runtime` (where its code can run). See
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md) for
the rules and the [workspace guide](./AGENTS.md) for how to add or change
a crate.

| Crate | `kind` | `runtime` | Responsibility |
| --- | --- | --- | --- |
| [`collective-runtime`](./collective-runtime/README.md) | `kit` | `deterministic` | Provides clocks, seeded randomness, cancellation, and bounded concurrency independent of the executor. |
| [`collective-object`](./collective-object/README.md) | `contract` | `no_std` | Encodes and verifies stored objects, access envelopes, commit history, collection policies, signed heads, and shard manifests. |
| [`collective-fs`](./collective-fs/README.md) | `contract` | `deterministic` | Checks namespaced entities and required children, builds public snapshots in memory, and resolves draft paths for directory listings and file or range reads. |
| [`collective-storage`](./collective-storage/README.md) | `contract` | `deterministic` | Defines `LocalStore`, checks storage budgets and completeness, and plans eviction and garbage collection. |
| [`collective-transport`](./collective-transport/README.md) | `contract` | `deterministic` | Defines peer networking interfaces, checks scoped contacts and session proofs, and routes bounded requests and chunked byte streams. |
| [`collective-host`](./collective-host/README.md) | `implementation` | `deterministic` | Coordinates local reads and edits, commits, publication, and verified replication between peers. Experiments can find a first peer and remember scoped serving keys across restarts. |
| [`collective-http`](./collective-http/README.md) | `implementation` | `io` | Sends and serves bounded HTTP/1.1 calls and opt-in bulk transfers over supplied streams. Isolates verified sessions from address-only reuse and provides loopback TCP for the request-only preview. |
| [`collective-sim`](./collective-sim/README.md) | `implementation` | `deterministic` | Simulates time, task scheduling, storage, and peer traffic for repeatable experiments. |
| [`collective-tokio`](./collective-tokio/README.md) | `implementation` | `io` | Supplies standalone hosts with monotonic time, OS-seeded randomness, and Tokio task groups. |
| [`collective-cli`](./collective-cli/README.md) | `binary` | `io` | Joins, lists verified directories in, reads verified files from, and shares confirmed public directory snapshots over loopback, standalone or with an explicit foreground host and account-local control. |
| [`collective-parity`](./collective-parity/README.md) | `binary` | `io` | Checks loopback TCP object exchange and compares simulated filesystem reads with standalone processes. Not shipped. |
| [`collective-sim-cli`](./collective-sim-cli/README.md) | `binary` | `io` | Runs simulated host workloads and scorecard comparisons, with separate experiments for finding and recognizing peers, filesystem reads, shard partitioning, transfer, and recovery. |
