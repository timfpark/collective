# collective-runtime

- **Kind:** `kit`
- **Runtime:** `deterministic`
- **Workspace dependencies:** None

## Responsibility

`collective-runtime` owns the runtime-neutral, deterministic execution
primitives shared by Collective's core contracts, host protocol logic,
deterministic simulator (`collective-sim`), and production runtime adapters
(`collective-tokio`), as specified in
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md) and
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md).

## Public boundary

- **Clock and timers (`clock`):** Exact integer-nanosecond `InstantNs`,
  `DurationNs`, epoch-rooted display `WallTimeNs` / `WallClockEpoch`,
  `TimeoutError`, the object-safe `Clock` trait (`ClockExt`, `timeout`,
  `timeout_at`), and a deterministic `ManualClock`.
- **Seeded randomness (`rng`):** `DeterministicRng`, `CryptoRng`, `RngSource`,
  `RngStream`, `CryptoRngStream`, and a pinned portable pure-Rust ChaCha20
  implementation (`ChaCha20Rng`, `ChaCha20RngSource`) with domain-separated
  sub-stream derivation and exact integer range sampling without floating-point
  drift.
- **Cancellation and structured tasks (`cancel`, `task`):** Cloneable,
  hierarchical `CancellationToken` (`DropGuard`, `CancelledFuture`), the
  object-safe `TaskSpawner` / `TaskAbortHandle` seam, and per-host `TaskGroup`
  / `TaskGroupHandle` with synchronous shutdown cancellation and waiter
  cleanup.
- **Deterministic bounded concurrency (`channel`, `semaphore`, `select`):**
  Strict-FIFO bounded MPSC channel (`bounded_channel`), strict-FIFO counting
  `Semaphore` with RAII `SemaphorePermit` / `OwnedSemaphorePermit` and
  cancellation-safe waiter cleanup, and deterministic priority-ordered
  `select_biased` functions and macro.

Core host and contract crates depend on these traits and primitives instead of
ambient OS clocks, OS entropy, threads, `HashMap`, or randomized `tokio::select!`.
