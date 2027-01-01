# Inside the read-only trial

Use the [workspace guide](../../../AGENTS.md) and
[ADR 0042](../../../../docs/adrs/0042-read-only-snapshot-mounts.md).
The trial owner stands in for a foreground session, not a new service.

- [View](../../src/view.rs): one table per owner. Bind an inode to a
  checked relative path, join slot and immutable source instance. Never
  treat a path as a host filename. Use the [existing reader](../../../collective-fs/src/draft/reader.rs)
  for resolution and for ranges from the verified file. Directory cookies
  belong to one handle, not to the current alias list.
- [Source](../../src/source.rs): each fixture has its own bare-CID source.
  Share a 16 MiB least-recently-used cache, not the source maps. Stage
  hits, misses and claims together. Only a successful, authorized request
  can change cache contents or recency. The example checks the modeled
  request cost against the host encoder without a sibling dependency.
- [Paired control](../../src/benchmark.rs): use the ordinary path reader
  directly with the same `Attempt` and cache. Only trial views inject a
  missing, corrupted or once-dropped object; ordered per-CID request
  tracing is opt-in per trial view (enabled for single-visit timed arms,
  disabled for multi-task operator mounts). Charge both attempts on a
  drop. A cache hit never triggers a fault. Do not infer real traffic
  from the source ledger.
- [Control](../../src/control.rs): hold the view lock through the reply,
  not across verification, waits or kernel notifications. Serialize name
  changes through revocation, drain and invalidation. Cancel by request
  ID. Closing an old handle cannot affect a replacement. A failed
  invalidation closes the view.
- [Linux adapter](../../src/linux/adapter.rs): three dispatch threads leave
  one for interrupts and overload. Verify the caller even on an open
  handle. Linux sends release and forget without credentials; these can
  only discard state. Only verified misses get a short negative lifetime.
  Invalidate by entry and by inode, including all mapped pages.
- [Foreground owner](../../src/linux.rs) and [mount point](../../src/linux/point.rs):
  pass the existing FUSE 3 helper's descriptor to `Session::from_fd`.
  Do not let a library drop guard unmount by pathname. Check the
  [mount receipt](../../src/receipt.rs) before normal unmount and verify
  removal before deleting the original empty directory. `run_trial` lends
  a `TrialSession` only to one callback after the same terminal review.
  Return the receipt only after verified cleanup. Never reuse consent.

## Driver-free checks

From the repository root:

```sh
cargo test --locked -p collective-mount
cargo test --locked -p collective-cli --features mount-trial \
  --example mount-trial
./tools/check
```

The [contract tests](../../src/tests.rs) use an in-memory kernel double,
including the stalled-source races. The second command opts into building
the example and, on Linux x86-64, its adapter. It runs only fixture and
option tests. Neither command mounts anything. `./tools/check` enforces
isolation but deliberately skips isolated builds. The
[operator gate](../external/README.md) is separate.
