# What takes up space on the volunteers' disks?

From the repository root, run the [Stage 2 smoke workload](../../../../scenarios/smoke/stage2-edits-and-departures.json)
on direct and simulated Tor links:

```sh
cargo run --locked -q -p collective-sim-cli -- storage-experiment \
  --seeds 1000 --output "$TMPDIR/storage.json"
```

Omit `--seeds` for all five smoke seeds or `--output` for the summary
alone. Each run must match the ordinary run without observation, including
the event trace, traffic and scores. This synthetic, in-memory experiment
does not predict one household's disk use. Do not pass it to `compare`.

## Read one run

In `storage_experiment` JSON (schema 1), match the scenario and profile
SHA-256 hashes and the seed. `warmup` covers initial placement. Only
`measurement` contributes to [hosting cost](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#3-hosting-cost).
Both show `per_host` by numeric disk slot and the community `aggregate`.
The workload has 20 slots. A sleeping disk keeps its charge. A departed
disk keeps only its earlier charge.

`*_byte_ns` measures **bytes times nanoseconds**, not final occupancy.
Divide by `end_ns - start_ns` for mean bytes. For each disk and the
aggregate, these six counters sum to `durable_byte_ns`:

- `current_content`: leaf data in the newest active edition.
- `history_only_content`: leaf data needed only by older active editions.
  Count a shared object once per disk, preferring current over history.
- `framing_links_indexes`: the rest of those leaves and all active branch
  bytes, including names and links. The control has no shard index.
- `local_metadata`: flushed local records, including the pin records.
- `unreclaimed`: entire objects known only from retired editions, until
  collected or referenced again.
- `unknown`: corrupt or unclassified bytes, not presumed waste.

`annotations` counts whole objects under durable pins and explicitly
volunteered tracked roots, following locally verified links. The two
sets can overlap (`pinned_and_volunteered_byte_ns`). **Do not add them**
to the six counters. Participation alone is not a volunteer commitment.

Divide `measurement.aggregate.durable_byte_ns` by
`measurement.u_corpus_byte_ns` to reproduce `storage_gb_per_useful_gb`.
The denominator counts logical positions and revisions, not copies.
An unchanged position counts once across editions. Retirement removes
unique logical bytes only after grace, even if collection was immediate.

Smoke has no retirements or explicit volunteer commitments. Run the
[small fixtures](../../src/stage2/observer/storage/tests.rs) for those
cases, including collection versus unpinning alone:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  stage2::observer::storage
```
