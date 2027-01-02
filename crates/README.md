# Workspace crates

Each [workspace member](../Cargo.toml) declares a `kind` (which crates it
may depend on) and a `runtime` (where its code can run). See
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md) for
the rules and the [workspace guide](./AGENTS.md) for how to add or change
a crate.

| Crate | `kind` | `runtime` | Responsibility |
| --- | --- | --- | --- |
| [`collective-runtime`](./collective-runtime/README.md) | `kit` | `deterministic` | Provides clocks, seeded randomness, cancellation, and bounded concurrency independent of the executor. |
| [`collective-object`](./collective-object/README.md) | `contract` | `no_std` | Encodes and verifies frozen public objects, history and signed collection records, plus separate drafts for simulation and preview. |
| [`collective-fs`](./collective-fs/README.md) | `contract` | `deterministic` | Builds and verifies adaptive public filesystem v1 editions and separate draft snapshots. Checks preview links and provides experimental directory layouts and temporary snapshot membership. |
| [`collective-storage`](./collective-storage/README.md) | `contract` | `deterministic` | Defines `LocalStore` and account-store protection, models recovery in memory, checks budgets and completeness, and plans eviction and garbage collection. |
| [`collective-transport`](./collective-transport/README.md) | `contract` | `deterministic` | Defines peer networking interfaces, checks scoped contacts and session proofs, and routes bounded requests and chunked byte streams. |
| [`collective-host`](./collective-host/README.md) | `implementation` | `deterministic` | Coordinates local reads and edits, commits, publication, verified public release reads and replication between peers. Experiments can find a first peer and remember scoped serving keys across restarts. |
| [`collective-http`](./collective-http/README.md) | `implementation` | `io` | Sends and serves bounded HTTP/1.1 calls and opt-in bulk transfers over supplied streams. Isolates verified sessions from address-only reuse and provides loopback TCP for the request-only preview. |
| [`collective-mount`](./collective-mount/README.md) | `implementation` | `isolated` | Translates Linux FUSE requests to bounded verified reads of synthetic public snapshots. Opt-in trial only. |
| [`collective-sim`](./collective-sim/README.md) | `implementation` | `deterministic` | Simulates time, task scheduling, storage, and peer traffic for repeatable experiments. |
| [`collective-storage-fs`](./collective-storage-fs/README.md) | `implementation` | `io` | Implements single-owner `LocalStore` with protected SQLite WAL, crash recovery, encrypted backup and verified restore, logical and disk limits, key rotation, store retirement, and separate storage and signing keys in KeePassXC or the macOS Data Protection Keychain. |
| [`collective-tokio`](./collective-tokio/README.md) | `implementation` | `io` | Supplies standalone hosts with monotonic time, OS-seeded randomness, and Tokio task groups. |
| [`collective-working-folder`](./collective-working-folder/README.md) | `implementation` | `io` | Checks caller directories and fixed exclusions, registers working folders and tracks retained local editions in protected account metadata. |
| [`collective-cli`](./collective-cli/README.md) | `binary` | `io` | Joins, browses and reads public snapshots over loopback. Offers up to four separately confirmed, named shares. Registers working folders and manages protected storage, standalone or through a foreground host. Supports key rotation, retirement, and offline backup, restore and reconciliation. Saves and publisher identity are internal only. |
| [`collective-parity`](./collective-parity/README.md) | `binary` | `io` | Checks loopback exchange, filesystem reads, scoped TLS and HTTP connection retirement, with gated LAN roles for the supervised lab. Compares protected storage with memory and simulation and reopens working folders across processes. Tests public collection signatures offline. Not shipped. |
| [`collective-sim-cli`](./collective-sim-cli/README.md) | `binary` | `io` | Generates filesystem inputs, benchmarks snapshot membership, compression and experimental content encryption, and runs simulations for scorecards, correlated availability, per-host serving load and fairness, paired service interruptions, hosting and repair costs, cost calibration and sparse reads at scale, two-home placement and verified file access, transport sensitivity, library replays, offline reader grants, reader, holder and publisher privacy, peer discovery and recognition, blog publication and catch-up, snapshot membership, filesystem reads and edits, shard partitioning, transfer, and recovery. Measures independent shares on loopback and in simulation. Collects separate advisory CLI walkthrough evidence. |
| [`collective-storage-trial`](./collective-storage-trial/README.md) | `binary` | `io` | Replays synthetic workloads on memory, SQLite, redb and file stores. Checks interrupted saves and disk protection separately from matched timing runs. Analyzes disk evidence. Not shipped. |
