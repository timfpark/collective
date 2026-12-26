# `collective-runtime` internals

## Reproducible results

- [`clock`](../../src/clock.rs): Keep `InstantNs` and `DurationNs` arithmetic
  in integer nanoseconds, never floats. `ManualClock` orders timers by
  deadline, then registration sequence. Timeouts poll the work before its
  timer, so the work wins ties.
- [`rng`](../../src/rng.rs): Derive portable ChaCha20 substreams from the
  seed and tags, not the parent's stream position. `derive_key_raw` uses
  length-prefixed inputs and separate domains for scopes, protocol streams,
  and cryptographic streams. Range sampling stays integer-only.
- [`select`](../../src/select.rs): Start at the first branch on every poll.
  The macro drops losing futures before running the winning branch body.

## Waiters and cancellation

Channels, semaphores, and cancellation tokens use increasing registration
IDs for strict FIFO ordering. Update waiter state under the lock, then
release it before waking tasks or dropping displaced wakers. Either action
can re-enter the same primitive.

- [`channel`](../../src/channel.rs): `ChannelState` counts buffered messages,
  reservations, and unclaimed grants against capacity. Dropping a waiting
  sender's future removes its waiter and passes any grant to the next sender.
- [`semaphore`](../../src/semaphore.rs): `SemaphoreState` never skips a
  request that needs more permits than are available. On cancellation, return
  any grant and retry the queue: removing even an ungranted head can unblock
  smaller requests.
- [`cancel`](../../src/cancel.rs): Cancellation visits tokens breadth-first,
  collecting each token's wakers in registration order. Dropping a
  `CancelledFuture` unregisters its waiter immediately.
- [`task`](../../src/task.rs): `TaskGroupInner::shutdown` marks task slots
  aborted before cancelling tokens and drops pending futures before invoking
  cancellation wakers. A reentrant wake must not resume an aborted task.

See [runtime primitive tests](../../tests/runtime_primitives.rs) for ordering,
permit handoff, and reentrant shutdown cases.
