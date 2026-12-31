# Paired recovery experiments

`recovery-experiment` compares full copies with systematic Reed-Solomon
storage. Both arms replay each locked scenario, profile and seed from
scratch. The runner verifies provenance, replay, safety and identical
edition histories, including the [ADR 0015](../../../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md)
32 KiB cuts, manifests and flat directory. No partition or shape override
is allowed. The command does not change the scorecard or select a policy.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli recovery-experiment full \
  --k 3 --m 2 --hot-replicas 1 --boundary-tier coded \
  --jobs 8 --output "$TMPDIR/recovery-full.json"
```

For development only, `smoke` and `full` accept `--seeds` and repeatable
`--scenario` subsets of the locked inputs. The smoke DAG fits in a root
shard; use `--boundary-tier coded` to exercise fragments there.

- `--k` sources and `--m` parity positions default to 3 and 2. Both must be
  positive and sum to at most 255. `--hot-replicas` defaults to 1; zero
  disables scheduled hot copies, **not** local pins or initial holdings.
  Roots, cuts with outgoing handoffs, edition indexes and recovery metadata
  stay whole. A cold shard gets one position per additional participating
  disk. Unfilled positions remain visible.
- `--boundary-tier off` (default) uses only the locked dataset. `coded`
  or `full` adds the **same supplemental workload to both arms**: a
  two-policy chain and an access envelope linking an encrypted commit for
  each data root. The control always keeps full copies. The candidate
  either codes these cuts or keeps them whole. These objects cost storage
  and traffic but never enter the locked edition or its index.

## Separate Holdout gate

Freeze choices on Full first. Use the same parameters once on the complete
Holdout suite for acceptance, never for tuning. No seed or scenario
selection is allowed.

```sh
target/release/collective-sim-cli recovery-experiment holdout \
  --k 3 --m 2 --hot-replicas 1 --boundary-tier coded \
  --jobs 8 --output "$TMPDIR/recovery-holdout.json"
```

## Reading the JSON

Compare `control` and `candidate` within a `pairs` row. Keep `direct` and
`tor` separate. The [shard report fields](./shard-experiments.md#reading-a-pair)
cover verified read latency, logical edits, transmission and storage time.
The following fields belong only to recovery reports:

- `departures` identifies publisher loss and correlated host groups. Its
  loss and restoration measures count flushed **objects**, never symbols.
  `recovery.waves` samples each wave just after departure and at the
  inclusive deadline. `recovery.final` uses the same audit at the end.
  `complete_flushed_copies` counts retained shard copies; available copies
  exclude sleepers. `reconstructable_shards` requires a complete available
  inventory and record and successful decoding from distinct online disks.
  It does not imply network reachability or a complete replica.
- `reconstructable_by_failure_margin` groups those decoded shards by the
  number of further arbitrary disk losses the **archive alone** can take:
  `min(verified positions - k, online inventory-and-record disks - 1)`.
  Zero means one more loss could break recovery. Too few inputs produce
  no margin entry; a verification error during decoding aborts the run.
  Compare with `shards_without_available_copy`
  and `shards_with_one_available_copy`, not a sum of copies and fragments.
  `boundary_shards_without_available_copy` counts policy or envelope cuts
  with no online full copy; `reconstructable_boundaries_without_available_copy`
  counts the subset recoverable from the archive.
- `repair_window_wire` counts all honest traffic at both endpoints.
  `recovery.repair_window` counts the union of repair windows once.
  `repair_byte_amplification` divides background **transmitted** bytes
  (including metadata and failed attempts, excluding reader traffic) by
  successfully restored object and fragment bytes after deduplication.
  No restored bytes gives `null`. Each wave also reports its own ratio.
  Sleeping disks stay assigned. Check peak sleeping positions, sleep
  duration and steady-state traffic for unnecessary repairs. Unlike the
  repair windows, `total_rebuilt_fragments` and `total_copies_from_fragments`
  include completed reconstructions even in runs with no departures.
- `final_storage.durable_bytes` includes all objects, pins, indexes,
  inventories, records and fragments on surviving disks. `recovery_storage`
  breaks down charges **already included** in `metadata_bytes`. Source
  bytes include length prefixes and zero padding. Fragment storage includes
  source and parity bytes plus local keys and namespace charges.
