# Unpinning editions and reclaiming space

Choose the [retirement operation](../../src/retire/mod.rs) by what should
survive:

- [`Host::unpin_root`](../../src/retire/sweep.rs) removes a pin without
  deleting objects or changing replication. `retire_root` and `retire_roots`
  also stop tracking by default and suppress rediscovery until explicit
  local opt-in.
- `RetireMode::UnpinOnly` leaves objects in place. Inspect `RetiredEdition`
  for known orphans versus objects whose reachability is uncertain. Set
  `untrack_roots` to `false` to keep tracking during retirement.
- `CollectUnreferenced` sweeps the full store by default. Use
  `SweepScope::RetiredSubgraph` to narrow it or `collect_garbage` to sweep
  without retiring a root. Incomplete required reachability blocks deletion.

Use [`pin_history_root`](../../src/retire/retention.rs) for lasting archival
retention or `reserve_cache_cids` for temporary protection of individual
local objects. [`RetireOptions`](../../src/retire/types.rs) can also protect
a subtree, a partial replica with explicit stop boundaries, or an exact set
of CIDs.
