# `collective-tokio` internals

- [`clock`](../../src/clock.rs) uses Tokio's monotonic clock for both elapsed
  nanoseconds and absolute deadlines. Keep the same origin across clones.
- [`rng`](../../src/rng.rs) obtains a full 256-bit seed at the process edge.
  The runtime's `ChaCha20RngSource` separates scopes, protocol streams, and
  cryptographic streams. Never substitute a seed after an entropy error.
- [`task`](../../src/task.rs) schedules the managed future and forwards abort
  requests to Tokio. The [runtime task group](../../../collective-runtime/src/task.rs)
  owns the pending futures, child groups, cancellation tokens, and joins.

The [adapter tests](../../tests/adapter.rs) use paused Tokio time and explicit
task handoffs rather than real-time delays.
