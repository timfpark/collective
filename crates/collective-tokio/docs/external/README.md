# Using `collective-tokio`

The [crate root](../../src/lib.rs) exposes three adapters for the
[runtime contracts](../../../collective-runtime/docs/external/README.md).
The binary supplies the Tokio runtime and wires these services into each host.

- [Time](../../src/clock.rs): Enable Tokio timers and share one `TokioClock`
  across components that exchange deadlines. Use `Clock` for sleeps and the
  runtime's timeout helpers for deadlines.
- [Randomness](../../src/rng.rs): Call `os_rng_source` once per host start.
  Propagate any seeding error. Keep each stream for its intended use:
  requesting the same tag in the same scope and domain restarts that stream.
- [Tasks](../../src/task.rs): Create `TokioTaskSpawner` with the runtime's
  `Handle` and pass it in an `Arc` to `TaskGroup::new`. Give workers a group
  handle, not the raw spawner. Shut down or drop the group before stopping
  the runtime.
