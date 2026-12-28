# Commit storage, history, and enrollment

[`write_commit`](../../src/commit/mod.rs) holds the write gate while checking
the local data root and any locally retained keyed parents. The commit links
only its data root. `persist_commit_locked` saves the commit, optional access
envelope, pins, and pending tip changes (`collection.local_commits`) in one
flush. Only bare CIDs go into tip records. `commit_eager_revocation` accepts
a re-encrypted data root and carries no parent keys into the new commit.

- `load_history_object` shares the [configured reader](../../src/host/types.rs)
  between direct reads and both walks. Validate the whole object before
  caching peer bytes. Use `decode_commit_bytes` for retained keyed parents
  too. [Envelope reads](../../src/host/access.rs), including offline
  enrollment, use `decode_access_envelope_bytes` with their own layout
  setting. `decode_commit_data_root` accepts the layouts enabled by history
  or [DAG nodes](./edit.md) without selecting an entity decoder. Enabling
  history alone does not switch the DAG reader or writer.
  See the [mixed-history tests](../../tests/commit_history/namespaced.rs).
- [`walk.rs`](../../src/commit/walk.rs) follows payload parents breadth-first
  through `CommitLoader`. Bound the walk and deduplicate by CID. A missing
  ancestor is a stop reason; a wrong key or link mismatch is a hard error.
  Choose the [read scope](./host.md#read-session) once, before loading
  even the outer envelope. Commit and index loaders inherit that scope;
  no hop can enable peer fallback on a local reader.
- [`history_index.rs`](../../src/commit/history_index.rs) builds separate,
  unencrypted archival pages. Only paged chains link a previous index;
  rolling windows must not retain earlier windows.
- [`enrollment.rs`](../../src/commit/enrollment.rs) checks transitive keyed
  ancestry offline before rewrapping. Under a withholding policy, missing
  or unchecked ancestors block a direct rewrap. Even an explicit grant of
  all history must validate retained ancestors and respect the inspection
  limit. [Conflict resolution](./collection.md#conflict-evidence-and-review)
  calls the same guard before sharing retained commit keys and reuses the
  history page encoder inside its own atomic batch.
