# When does a file need an index?

Run FSX-15 from the repository root. The first command checks local
edits. The second repeats the checks before measuring reads. Both use
generated public bytes in memory. Only the reports go to disk.

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case manifests --output "$TMPDIR/manifests-local.json"
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case manifests --seeds 1000..=1004 --output "$TMPDIR/manifests-reads.json"
```

## Hold the data and directories fixed

A manifest tells the reader which data objects make up a file. All three
arms use [ordered directories](./directory-experiment.md), the same serial
[read schedule](./filesystem-experiment.md#pairing-the-observations) and
[inline `file` v3](../../../../spec/formats/draft-file-cutoffs-v0.md)
from zero through 16,384 bytes. Above that, cut the final bytes with
[Gear](./filesystem-corpus.md#comparing-content-defined-cuts): 64 KiB
minimum, 256 KiB target, 1 MiB maximum, short tail allowed. Check the
same ordered lengths and content identifiers (CIDs), including repeats.

- `flat` writes one v3 part list up to **256 occurrences and 256 MiB**.
  Unsupported checkpoints have no root or timing. Returning from one
  requires a fresh import, not an incremental edit.
- `indexed` is the prior [combined](./filesystem-experiment.md#combined-public-tree)
  policy. Use [anchored `file-index` v1](../../../../spec/formats/draft-file-index-v0.md)
  groups of 8–16 at every level, even for one part.
- `adaptive` uses the flat list whenever it fits and the anchored index
  otherwise. Shrinking restores the smaller form. Invalid encodings fail
  rather than triggering a different writer.

`parts-256` repeats `aHs1` for 16 MiB: 256 minimum-size occurrences
of **one** CID. Appending one byte requires an index. `max-flat` repeats
`Z` for 256 MiB: 256 maximum-size occurrences. `large` adds 17 bytes.
Every part is checked against the logical file, including bytes outside
the timed prefix, random, boundary-spanning and tail ranges. Read the
257-part short-tail file in full and reopen the original scan last.

## Read the evidence

Match `fixture_sha256`, then `file_manifests.layouts[]` in the local
report to `layouts[].control` in the network report. `combined_inputs`
indexes eligible graphs for later experiments. Eligibility requires the
[exact history check](./filesystem-corpus.md#comparing-histories), not
just matching `ordered_parts_sha256` or replay. A single different root
or reachable byte **within** a policy blocks the comparison.

`work` counts all encodes, even repeated objects. `fresh_work` is the
independent import. `delta` counts new raw objects once against the parent
and retained data by occurrence. `retained_history_bytes` counts each raw
object once across supported citations. Peaks are the largest individual
content buffer or splice window, old or new part count and verified reader
cache, not process memory.

For example, on `parts-257` the adaptive writer encoded 9 objects
(67,740 bytes) but added only 8 (2,173 bytes). It kept all 16 MiB of
old data. `truncate` restored the exact `parts-256` edition without
encoding a data leaf.

Each network's `cold_file_metadata` compares **every** matched one-shot
file request with flat. More than two extra requests fails the adaptive
arm. `costs.logical_lookups` includes hits, `serial_fetches` counts
remote dependencies, `object_requests` includes retries and `round_trips`
counts completed replies. Separate directory, file metadata and data
requests. The dropped last call must succeed on its one charged retry.
Missing and corrupt replies earn no useful bytes or latency sample.

## Five development seeds

On each network the adaptive arm added **zero** metadata requests over
flat on all 69 matched file operations per seed. The prior index needed
four versus one on the original sequential read. Both fetched 30 data
objects. Below are p50/p95 milliseconds and useful MiB/s for that read
alone (5/5 verified per cell), not the repeated-data probes.

| Network | Arm | Cold ms | After listing ms | Cold / after listing MiB/s |
| --- | --- | ---: | ---: | ---: |
| Direct | Flat | 5202/5209 | 5155/5161 | 1.538 / 1.551 |
| Direct | Indexed | 5268/5278 | 5226/5227 | 1.518 / 1.531 |
| Direct | Adaptive | 5202/5206 | 5153/5159 | 1.538 / 1.552 |
| Simulated Tor | Flat | 13663/13681 | 12707/12730 | 0.586 / 0.630 |
| Simulated Tor | Indexed | 14444/14503 | 13500/13550 | 0.554 / 0.593 |
| Simulated Tor | Adaptive | 13649/13674 | 12675/12736 | 0.586 / 0.631 |

The adaptive cold 64 KiB read across the original first cut cost 392,143
wire bytes (5.98 times the answer) on each network. Per seed, 127/131
adaptive and indexed cold requests verified, versus 98/101 supported
flat requests. Only scheduled failures had censored, null p50 and p95.
Every supported read verified after listing and again with **zero**
retained traffic and no throughput estimate. These are simulations, not
a Gear speed claim, a default change or protected FSX-18 evidence.
