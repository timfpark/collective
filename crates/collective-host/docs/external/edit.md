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

Use `encode_dag_node_object` and `decode_dag_node_for_ref` for individual
[core `dag-node` v1](../../../../spec/formats/draft-namespaced-dag-node-v0.md)
objects. In a traversal callback pass the current CID to
`decode_dag_node_object`. An unknown schema stops that path; it does not
mean the node has no children. Old citations and untouched references
keep their exact bytes.

Edits read offline by default and never advertise the new root. Inspect
[`EditDiff`](../../src/edit/types.rs) for the new edition's additional
objects, not the number of local writes. If prior membership is incomplete,
the result can be an upper bound. Set `require_exact_diff` to reject that
case, or supply verified membership from
[`Host::edition_members`](../../src/host/traversal.rs).
