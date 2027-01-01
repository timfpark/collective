# Reconciliation and repair

[`Host::start`](../../src/host/mod.rs) spawns
[`ReplicationEngine::run_loop`](../../src/replication/engine.rs) in the host's
`TaskGroup` when configured. Timer ticks and coalesced wakeups drive the loop.
[Manual passes](../../src/host/control.rs) share its `reconcile_gate`; storage
writes and flushes use `storage_write_gate`.

In the [replication module](../../src/replication/mod.rs):

- `reconcile_once_locked` shares one `tainted_peers` set across root discovery
  and [object probes and pulls](../../src/replication/fetch.rs) for all roots.
  Exclude peers returning corrupt bytes or malformed responses for the rest
  of that pass only.
- `reconcile_single_root` checks the tracking generation and cancellation
  token so stale work cannot resume after retirement and re-admission.
  Follow verified visible links, not application payloads.
- Keep `ReplicationEvent` output-only. Bracket the existing probe loop,
  emit `Pull` once before failover and `Staged` only after a successful
  store. Never consult the sink for holder state, deadlines or scheduling.
  A dropped pass may have no terminal event.
- Keep `DiagnosticDeferral` separate from observation. Only the experimental
  reference installs it before startup. Report real root replies, including
  negatives. A deferral after the probe loop must not change holder counts,
  report a healthy root or skip voluntary, partial or unflushed work.
- `RepairTrial` excludes that diagnostic. Only an empty automatic
  destination one copy short with at least two complete replies can
  wait. Check before dispatch and after verifying the root, before
  staging anything. Race both checks against host and root cancellation.
  `Superseded` ends a verified pull without storing it. `settled` sees
  the local pass result, not a promise that every pass will finish.
- [Persist detached subtree roots](../../src/replication/partial_holdings.rs) in
  [`replication.partial_holdings`](../../src/retire/retention.rs) when an
  ancestor is not stored. The [host-wide mark phase](../../src/retire/mark.rs)
  protects these copies after restart if their owner is still tracked.
- On plain untracking, stale cleanup drops only its own generation's
  in-flight claim under the write gate. Keep durable writes and other
  owners' objects, and hold the [deletion guard](../../src/shard/state.rs)
  across the remaining deletes. Deliberate retirement handles its own cleanup.
- Use `LocalStore::is_object_durable` for
  [completeness](../../src/replication/completeness.rs), not the in-memory
  unflushed set. [`PassWorkGuard`](../../src/replication/control_state.rs)
  accounts for work even on failed passes.
