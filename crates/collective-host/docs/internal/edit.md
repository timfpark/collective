# Path rewrites and reachability

[`edit_dag`](../../src/edit/mod.rs) delegates to the
[rewrite engine](../../src/edit/engine.rs). It merges paths into a trie and
rebuilds shared ancestors once, bottom up. The
[draft adapter](../../src/edit/dag_node.rs) implements
[`DagEditCodec`](../../src/edit/types.rs) for [`DagNode`](../../src/dag.rs);
keep payload-specific navigation out of the engine.

- **Stage reads:** Offline edits hold the write gate from the first read.
  Remote-assisted edits keep fetched bytes in `StagedRemoteObjects` and take
  the gate for final verification and persistence. A no-op cannot populate
  the cache.
- **Count changes:** [`diff.rs`](../../src/edit/diff.rs) combines observed
  links with the [reachability index](../../src/host/traversal.rs) or uses
  supplied prior membership. Stop at known old members. Verify new subtrees
  before writing; never scan unrelated siblings to force an exact diff.
- **Select writes separately:** A reachable `ReplaceRef` can supply missing
  objects even when that reference is unchanged in a mixed edit. The
  [write transaction](../../src/host/publish.rs) persists reachable support
  with the new root before attempting optional cache inserts.
