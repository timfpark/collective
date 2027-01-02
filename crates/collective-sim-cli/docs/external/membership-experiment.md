# Reading two archives among thousands

Does keeping more names make an idle reader contact peers? Can a slow
read finish under the wrong name? Run the [SCM-5 trial](../../../../docs/adrs/0045-joined-snapshot-membership.md#matched-runs)
from the repository root with new, temporary output paths:

```sh
dir=$(mktemp -d "$TMPDIR/membership.XXXXXX")
cargo run --locked --release -q -p collective-sim-cli -- \
  membership-experiment smoke --output "$dir/small.json"
cargo run --locked --release -q -p collective-sim-cli -- \
  membership-experiment full --output "$dir/full.json"
cargo run --locked --release -q -p collective-sim-cli -- \
  membership-experiment stress --output "$dir/stress.json"
```

All traffic, including Tor, stays inside the simulator. The **catalog**
is the real [temporary membership implementation](../../../collective-fs/docs/external/README.md#temporary-snapshot-membership).
The **control** models the preview's eight fixed slots, shared cache and
read permits. It does not run the installed CLI or measure machine costs.
Neither arm changes the preview. Use the same executable and compare
two fresh output files byte for byte to check process replay.

The [SCM-6 comparison](../../../../scorecard/records/scm-6/README.md#simulated-reads)
found no extra traffic on matched reads. It keeps the eight-join
control: verifying 10,000 roots here does not measure idle process
memory. [Reproduce the paired runs](../../../../scorecard/records/scm-6/README.md#reproduce-the-comparison)
with the same executable as the machine companion.

| Mode | Distinct roots requested | Public seeds per profile |
| --- | --- | --- |
| `smoke` | 0, 1, 2, 8, 9 | 1000 through 1004 |
| `full` | Smoke plus 100, 1,000 and 10,000 | 10000 through 10019 |
| `stress` | 100,000 and 1,000,000, **prefix only** | 1000; no comparison |

## Read the report

`membership_experiment` v1 records the build, revision, plan, profile
hashes, ordered seeds and [fixture and operation hashes](./filesystem-corpus.md#replaying-public-membership-v1).
`schedule_sha256` covers the selected phases including extra pressure
checks. Read `populations[].profiles[]` separately for `direct` and `tor`.
Each `runs[]` entry counts a seed once after identical replay of each
arm's traces and observations. A missing call, unexpected result, unsafe
state or replay mismatch fails the command, not a cheaper sample.

- `catalog` verifies one directory per join, then checks 60 seconds idle
  and local controls. Compare `verified_joins` with `requested`, not
  `synthetic_metadata`. At eight, check `control` refuses a ninth and
  `catalog_with_space` admits it. Above eight the control is unsupported.
- `switch`, `uniform`, `skewed` and `burst` reuse those bindings, with
  empty caches and fresh links. The first three pause a virtual day
  halfway through 16 reads. The burst holds two replies, refuses a third
  read and releases music before town. Compare the same demand across
  sizes, not the cost of generating more inputs.
- At two, `walkthrough` and `churn` cover corrupt bytes, source loss,
  overlapping paths, failed admissions, cancellation, leave and a late
  reply after alias reuse. `pressure` shrinks the cache to one town root
  and tests eviction with and without a live pin. `shared` evicts a data
  object used by two versions and probes the separate notices share.

Read raw `setup`, `admissions`, `reads`, `idle`, `local_control` and
`independent_share` requests and wire bytes separately. Failed calls
count. `refetches` counts read requests for previously verified objects.
`cold_setup_evictions` excludes pressure during the phase (`evictions`).
`reader_progress` lists attempts in completion order by alias and join
generation. `elapsed_ns` includes failures; only verified reads have
`verified_ns`. `peer_wait_ns` sums fetch waits after setup, including
held replies and overlapping waits. There is no admission queue.
`drain_ns` measures cancellation or leave through release, not the time
spent stalled beforehand. Local work can take zero virtual nanoseconds.

`analysis` gives the median, middle half, p95 and worst seed by phase.
Latency uses nearest-rank p95 per seed, censored below 95% completion.
Cold pages lack both root and file; warm pages have both. Never drop a
failed seed to pair the rest. `paired_delta` is catalog minus control in
seed order, with raw integer differences and a median, 95% bootstrap
interval and two-sided Wilcoxon test in display units. Only Full has
enough pairs to assess an effect. No winner, new floor or Holdout run.

For stress, inspect `stress[].verified_prefix` and `stop_reason`. Try the
16 MiB catalog first and retry a budget refusal with 1 GiB. Stream and
hash all requested **metadata**, but offer only the first 70,000 roots
for admission. Stop at that cap regardless of free space. Neither
requested scale earns a score.

## Compare revisions

The [product evidence](./reports.md#opt-in-product-evidence) case
`membership-v1` reruns only admission, local controls and `switch`.
It compares like arms across revisions, not the two arms to each other.
`pr_smoke` measures both at eight. `nightly` adds the catalog at 10,000
on 20 Full seeds. Mixed links and the larger control are unsupported.

```sh
cargo run --locked --release -q -p collective-sim-cli -- \
  product-evidence collect --suite pr_smoke --case membership-v1 \
  --output "$dir/switch.json"
cargo run --locked --release -q -p collective-sim-cli -- \
  product-evidence validate --suite pr_smoke --case membership-v1 \
  --candidate "$dir/switch.json"
```

Both formats are advisory. Keep them out of Stage 2 `compare`, `record`
and `history`. Use the [separate machine trial](./membership-benchmark.md)
before reviewing limits. Never compare virtual time to wall time.
