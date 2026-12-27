# Measuring a filesystem read

From the repository root, run the same five seeds on the
[direct and simulated Tor profiles](../../../../scenarios/profiles/README.md).
Each seed runs twice on each profile with fresh hosts. The command fails
if the trace fingerprint or any observation differs on replay.

```sh
cargo run --locked -q -p collective-sim-cli -- filesystem-read \
  --output "$TMPDIR/reads.json"
cargo run --locked -q -p collective-sim-cli -- filesystem-read \
  --seeds 1000..=1004 --output "$TMPDIR/replay.json"
cmp "$TMPDIR/reads.json" "$TMPDIR/replay.json"
```

Omit `--output` for the terminal table alone. `--seeds` accepts subsets
of `1000..=1004`. This is a supplemental measurement, not a Stage 1 or 2
scenario, a Holdout run, a `compare` input or a Stage 4 walkthrough.

## Public draft snapshot

The [snapshot builder](../../../collective-fs/docs/external/README.md)
infers directories from these three paths. For `town-history-v1`, repeat
the exact UTF-8 bytes shown, with `\n` representing one byte `0a`.

| Path | Text | Copies |
| --- | --- | ---: |
| `town-history/page-07.txt` | `1890\n` | 1,024 |
| `town-history/page-08.txt` | `1891\n` | 1 |
| `atlas/legend.txt` | `North\n` | 1 |

The root content identifier (CID) must be
`818120339cbc7fc5153fdf0107bcc7ed6109e9389b74952117c8614b721ec829854142`.
Only the publisher starts with the seven objects. Both hosts use the
`broadband` settings. The reader knows that one publisher.

1. `cold_list` fetches the root and `town-history`. It verifies both
   file names, kinds and CIDs without downloading either file.
2. `first_open` verifies the directories again locally and fetches only
   the page 7 file and its single data object. The 5,120 bytes exceed
   the inline limit. This latency starts **after** the listing.
3. `repeat_read` verifies the same path and bytes from cache. Any network
   activity fails the run. Neither page 8 nor the `atlas` subtree may be
   fetched in any phase.

## Five paired seeds

Latency is the median virtual time through verification. Counts and bytes
are per operation and were identical across seeds. The simulated Tor
circuit opens during the listing and is reused for the file. For elapsed
time from the empty cache to verified file bytes, add `cold_list` and
`first_open` latencies **within each seed** before taking the median.

| Profile | Operation | Verified | Median ms | Local objects | Remote objects | Request bytes | Reply bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct | `cold_list` | 5/5 | 44.010 | 0 | 2 | 72 | 399 |
| Direct | `first_open` | 5/5 | 45.759 | 2 | 2 | 72 | 5,255 |
| Direct | `repeat_read` | 5/5 | 0 | 4 | 0 | 0 | 0 |
| Simulated Tor | `cold_list` | 5/5 | 964.458 | 0 | 2 | 72 | 399 |
| Simulated Tor | `first_open` | 5/5 | 541.382 | 2 | 2 | 72 | 5,255 |
| Simulated Tor | `repeat_read` | 5/5 | 0 | 4 | 0 | 0 | 0 |

For standalone parity, rebuild `fixture.inputs` from `text` and `copies`
in the `filesystem_read` JSON report. Match `root_cid`, `listed_files`,
`file_bytes` and `file_sha256`. Each `profiles.direct` or `profiles.tor`
entry gives the profile hash and `runs` by seed. Compare each phase's
ordered `lookup_cids` (including local hits) and `requested_cids` (actual
`GetObject` calls). `wire_bytes` counts reader requests (`tx_bytes`) plus
raw replies (`rx_bytes`) once, excluding HTTP and TCP framing.

`latency_ns` does not charge CPU or disk time, so a fully local read
takes zero virtual time. These results measure neither live Tor nor
human completion times.

For a **one-shot open from an empty cache**, see the
[paired archive experiment](./filesystem-experiment.md). It also repeats
the three operations above on this same snapshot.
