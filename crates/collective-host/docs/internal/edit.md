# Path rewrites and reachability

[`edit_dag`](../../src/edit/mod.rs) delegates to the
[rewrite engine](../../src/edit/engine.rs). It merges paths into a trie and
rebuilds shared ancestors once, bottom up. The
[draft adapter](../../src/edit/dag_node.rs) implements
[`DagEditCodec`](../../src/edit/types.rs) for [`DagNode`](../../src/dag.rs);
keep payload-specific navigation out of the engine.

- **Select the layout per object:** `decode_dag_object` runs steps 1-5
  with the configured serializations. The adapter selects the exact
  [node schema](../../../../spec/formats/draft-namespaced-dag-node-v0.md)
  and checks references before caching or transforming. Carry the writer's
  serialization in `EncodedNodeSpec` for both targets and ancestors, including
  keyed no-op comparisons. See the [vectors](../../tests/dag_edits_commits_retire/vectors.rs)
  and [mixed edits and blind relay](../../tests/dag_edits_commits_retire/namespaced.rs).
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
