# Paired shard experiments

To vary a filesystem layout while keeping these cuts and full-copy
placement fixed, use [`filesystem-shard-experiment`](./filesystem-shards.md).

`shard-experiment` runs one control and one single-factor candidate for
each **scenario, profile and seed**, then replays both from scratch. It
checks the input hashes and ordered seeds against the
[locked suite](../../../../scorecard/baselines/README.md). It runs `direct`
and `tor` separately, never `dual` or erasure coding. Run from the repo root:

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli shard-experiment smoke \
  --target-bytes 2048 --vary bloom --output "$TMPDIR/bloom.json"
target/release/collective-sim-cli shard-experiment full \
  --jobs 8 --vary implicit --output "$TMPDIR/full-pair.json"
```

The control uses the draft Merkle manifest, single-root subtree-weight cuts,
disjoint diamonds, a flat external directory and direct boundary handoffs
without hints. The minimum, target and maximum are 1,024, 32,768 and
4,194,304 raw bytes. `--target-bytes` changes the common starting target.
Repeat the Full command with **one** `--vary` value:

| Value | Candidate change |
| --- | --- |
| `implicit` | Walk verified links between entries and stops; no manifest |
| `multi-root` | Pack small sibling subtrees |
| `content-defined` | Anchor cuts on child CIDs |
| `target=65536` | Change the target size in bytes |
| `overlap=65536` | Permit shared subgraphs up to this byte weight inside multiple cuts |
| `paged` | Partition the entry directory by CID prefix |
| `bloom` | Add a per-shard Bloom filter |
| `prefix` | Add a Merkle prefix tree mapping object CIDs to candidate shard IDs |

Smoke uses only the Stage 2 DAG. For development, `--scenario` (repeatable)
and `--seeds` select subsets of the locked smoke or Full inputs. For example:

```sh
target/release/collective-sim-cli shard-experiment full \
  --scenario full-shared-dag-diamonds --seeds 10000..=10001 \
  --vary overlap=65536 --output "$TMPDIR/diamonds.json"
target/release/collective-sim-cli shard-experiment full \
  --scenario full-churn-edits-small-objects --shape deep \
  --vary multi-root --output "$TMPDIR/deep.json"
```

The [Full workloads](../../../../scenarios/full/README.md) include 4 KiB
leaves, shared graphs, in-place and prepend edits, retirement, departures
and sleep. `--shape deep` (depth 8, fan-out 2) and `--shape wide` (one
parent) are **supplemental probes**, not locked results. They reshape both
arms in memory, keeping the same source hashes, leaves, hosts and schedules.
Use one unshared Full workload with 2–256 leaves and no subtree edits.
Omit `--shape` for the locked workload.

## Separate Holdout gate

Only after fixing the comparison on Full, run the same factors once on
Holdout. Never tune on it. Filters, seed overrides and shape probes are
rejected. Neither normal tests nor other experiment commands run this gate.

```sh
target/release/collective-sim-cli shard-experiment holdout \
  --jobs 8 --vary implicit --output "$TMPDIR/holdout-pair.json"
```

## Reading a pair

Keep the canonical JSON temporary. Compare `control` and `candidate` within
each `pairs` row. Replay or safety failures abort the command. This is
measurement, not a decision about thresholds or placement:

- `editions` separates distinct raw objects, owned occurrences (including
  overlap), shards and reused IDs. Each edit reports new data objects and
  new shard IDs separately, transmitted bytes and time to durable copies
  (`null` on non-convergence). Never compare shard counts to the official
  `objects_pre_sharding` unit.
- `max_shard_bytes` and `max_shard_objects` are independent maxima. Manifest
  page counts are distinct CIDs within an edition. `reused_manifest_pages`
  counts the intersection with the previous edition; `new_index_and_hint_bytes`
  counts encoded directory and hint blocks absent there, not wire traffic.
- Opening speed includes read-side index lookups. Check verified versus
  eligible reads and censoring flags alongside p50/p95 and amplification.
  `read_object_fetches` counts verified remote objects on eligible reads.
  `read_metadata_round_trips` counts successful remote index and hint block
  fetches by readers over the whole run, excluding cache hits, replication
  and failed attempts. Retries still cost time and wire bytes.
- `final_storage` counts actual surviving stores after deduplication,
  including namespaced metadata. `storage_gb_per_useful_gb` uses the full
  measurement interval, not just this final snapshot.
- `window_wire` and `control_traffic_fraction` start at warmup's end;
  `total_wire` includes warmup. The matching metadata breakdowns include
  requests and replies at both honest endpoints. Pre-seeded copies cost
  storage but no wire bytes. `repair_window_wire` counts the union of
  departure windows; sleeping disks are not permanent departures.
