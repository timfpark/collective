# Saving and reading edition history

[`Host::commit_edition`](../../src/commit/mod.rs) saves an immutable commit
offline. Use `write_commit` for explicit author or timestamp metadata.
By default the host records a pending local tip, not a published head.
Use [explicit publication](./collection.md) to advance a living collection.
`Host::read_commit` reads a commit directly; `read_commit_via_envelope`
opens a wrapped commit. Both can contact peers on a local miss.

The default host keeps the original draft. For simulations, opt into
`HostConfig::with_history_format(HistoryFormat::NamespacedV1)` to write
namespaced editions and archive pages and read both formats in one walk.
`write_commit` and `write_history_index` preserve the supplied format:
use [`new_with_format` before signing](../../../collective-object/docs/external/history.md#commits).
Select [access envelopes](./host.md#save-or-publish) separately.
[Conflict resolution](./collection.md#resolving-competing-heads) uses both
settings without switching policy records or application schemas.
Neither draft is for durable data.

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

## Local-only reads

For [saved editions](../../../../docs/adrs/0023-working-folders-and-local-editions.md#one-history-not-two),
use `host.local_reader()` or `host.local_reader_with_cancel(token)`.
The [local reader](../../src/host/read.rs) never asks peers, even if
they hold the missing bytes.

- `read_commit` verifies just the requested commit and its single link
  to the data root. It does not require the root or parents to be present.
- `walk_commit_history` respects the walk limits and keys but always
  disables remote fallback. A missing start is `UnavailableLocally`.
  Report unavailable `stopped_parents` as gaps, not the start of history.
  `truncated` means the walk reached a limit.
- Start the [application reader](../../../collective-fs/docs/external/README.md#reading-a-path)
  at that commit's `data_root`. Use the local reader's `fetch_object_bytes`
  for the root and every child. Never replace an unavailable edition with
  a newer one. See the [CLI wiring](../../../collective-cli/docs/internal/README.md#working-folders).
