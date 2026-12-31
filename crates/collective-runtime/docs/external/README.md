# Using `collective-runtime`

The [crate root](../../src/lib.rs) re-exports the primitives below. Follow
the module links to the Rust `//!` and `///` comments for exact contracts
and error cases.

## Inject runtime services

- [`clock`](../../src/clock.rs): Use `Clock` for monotonic sleeps and
  deadlines. Wall time is for display only. Advance `ManualClock` explicitly
  in tests.
- [`rng`](../../src/rng.rs): Request a distinct stream from `RngSource` for
  each subsystem. With `ChaCha20RngSource`, the same seed, scope, and tag
  replay a stream independently of draws elsewhere.
- [`task`](../../src/task.rs): Wrap a `TaskSpawner` in a per-host `TaskGroup`.
  Share a `TaskGroupHandle` for spawning. Shutting down or dropping the group
  synchronously cancels child groups and drops pending tasks.

## Coordinate work

- [`cancel`](../../src/cancel.rs): Clone a `CancellationToken` to share a
  signal. Create a child token to let cancellation flow down but not up.
- [`channel`](../../src/channel.rs): Use `bounded_channel` for many senders
  and one receiver. Waiting senders get slots in first-in, first-out (FIFO)
  order. A full channel can accept messages later; a closed one cannot.
- [`semaphore`](../../src/semaphore.rs): Limit concurrent work with a
  `Semaphore`. It grants permits in FIFO order. Dropping a borrowed or owned
  permit returns it to the semaphore.
- [`select`](../../src/select.rs): The `select_biased` functions and
  `select_biased!` macro poll in declaration order. Put the branch that
  should win a tie first.
