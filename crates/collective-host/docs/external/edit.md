# Editing a Merkle DAG

[`Host::edit_dag`](../../src/edit/mod.rs) applies non-overlapping path edits
in one pass. Supply a [`DagEditCodec`](../../src/edit/types.rs) for your
payload format. The host rewrites the affected paths, reuses untouched
sibling references, and rejects an unchanged root before writing. In keyed
mode newly encoded objects get fresh keys
([ADR 0010](../../../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).

For the draft [`DagNode`](../../src/dag.rs) format, leaves hold opaque bytes
and branches map byte keys to child references. Use the
[built-in helpers](../../src/edit/dag_node.rs) to follow a path with
`resolve_dag_node_path` or apply `DagNodeEdit` operations with `edit_dag_nodes`.

The default reads and writes the original draft only. In simulation,
`HostConfig::with_dag_node_format(collective_object::CoreFormat::NamespacedV1)`
writes [core `dag-node` v1](../../../../spec/formats/draft-namespaced-dag-node-v0.md)
and reads both layouts in the same tree. An edit changes only the rewritten
paths. Old citations and untouched child references keep their exact bytes.
Choose [history](./commit.md) and [access envelopes](./host.md#save-or-publish)
separately. Neither draft is durable.

For individual objects use `encode_dag_node_object_with_format` and
`decode_dag_node_for_ref`. In a traversal callback pass the current CID
to `decode_dag_node_object_with_format`. An unknown schema stops that path;
it does not mean the node has no children.

Edits read offline by default and never advertise the new root. Inspect
[`EditDiff`](../../src/edit/types.rs) for the new edition's additional
objects, not the number of local writes. If prior membership is incomplete,
the result can be an upper bound. Set `require_exact_diff` to reject that
case, or supply verified membership from
[`Host::edition_members`](../../src/host/traversal.rs).
