# Saving and reading edition history

[`Host::commit_edition`](../../src/commit/mod.rs) saves an immutable commit
offline. Use `write_commit` for explicit author or timestamp metadata.
By default the host records a pending local tip, not a published head.
Use [explicit publication](./collection.md) to advance a living collection.
`read_commit` reads a commit directly; `read_commit_via_envelope` opens a
wrapped commit.

The default host keeps the original draft. For simulations, opt into
`HostConfig::with_history_format(HistoryFormat::NamespacedV1)` to write
namespaced editions and archive pages and read both formats in one walk.
`write_commit` and `write_history_index` preserve the supplied format:
use [`new_with_format` before signing](../../../collective-object/docs/external/history.md#commits).
This does not switch access envelopes, collection conflict handling, policy
records or data schemas. Neither draft is for durable data.

- **Follow parents:** [`walk_commit_history`](../../src/commit/walk.rs)
  follows parent references in the payload, not visible links. A retired
  parent or a bare reference to an encrypted parent can stop one branch
  without invalidating the current edition. Remote fallback is opt-in for
  walks.
- **Archive without keys:** Write a rolling window or paged
  [`HistoryIndex`](../../src/commit/history_index.rs) to retain selected
  editions independently of the latest commit.
- **Add readers:** [`enroll_commit_readers`](../../src/commit/enrollment.rs)
  checks which keyed history a new reader would inherit. To withhold that
  history, reject enrollment or write a fresh encrypted commit with only
  a bare parent CID, leaving the data root unchanged
  ([ADR 0013](../../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
