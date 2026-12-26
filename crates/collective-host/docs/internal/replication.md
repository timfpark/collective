# Reconciliation and repair

[`Host::start`](../../src/host/mod.rs) spawns `ReplicationEngine::run_loop`
in the host's `TaskGroup` when configured. Timer ticks and coalesced wakeups
drive the loop. [Manual passes](../../src/host/control.rs) share its
`reconcile_gate`; storage writes and flushes use `storage_write_gate`.

In [`replication.rs`](../../src/replication.rs):

- `reconcile_once_locked` shares one `tainted_peers` set across discovery,
  probes, and pulls for all roots. Exclude peers returning corrupt bytes
  or malformed responses for the rest of that pass only.
- `reconcile_single_root` checks the tracking generation and cancellation
  token so stale work cannot resume after retirement and re-admission.
  Follow verified visible links, not application payloads.
- Persist detached subtree roots in
  [`replication.partial_holdings`](../../src/retire/retention.rs) when an
  ancestor is not stored. This lets offline GC protect partial copies after
  restart if their owner is still tracked.
- Use `LocalStore::is_object_durable` for completeness, not the in-memory
  unflushed set. `PassWorkGuard` accounts for work even on failed passes.
