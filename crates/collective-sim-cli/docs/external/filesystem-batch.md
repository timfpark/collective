# Does fetching several pages together beat parallel requests?

**Fewer calls, not fewer dependent round trips.** On the cold 257-name
listing, one request per group cut 12 calls to five but added 402 bytes.
Both schedules took five dependent waves. Neither network showed a
consistent latency win.

Run FSX-17 from the repository root. This is an opt-in simulation over
generated public data. Only the report goes to disk.

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case batch --seeds 1000..=1004 --output "$TMPDIR/fsx17-reads.json"
```

## What changes

All three `arms[].schedule` values share [FSX-16's questions](./filesystem-parallel.md)
and one `control` with ordered directories and anchored file indexes.
The [history check](./filesystem-corpus.md#comparing-histories) compares
roots and complete reachable bytes across imports, edits and undo before
timing. The last read reopens the earlier file citation.

- `serial` issues one ordinary get at a time. `parallel` issues up to
  four, then waits for the group.
- `batch` admits the same independent pages from checked parents. It
  sends only distinct cache misses to the same publisher in one public
  reader session. A singleton or data object still uses an ordinary get.
  Neither paths nor file types cross the request boundary.

The two width-four schedules have the same 64 MiB cache and 20 MiB
working limit. Reserve 4 MiB per admitted object plus previously staged
bytes. Limit each encoded request to 259 bytes and each complete reply
to 4 MiB including framing. At most four objects and 16,778,252 wire
bytes can be in flight. Stop at the first identifier that would exceed
the request limit. If a reply would overflow, mark that item deferred
and try it once on its own. Never consult the writer for page sizes.

## Follow one exchange

In `arms[2].profiles.direct.runs[0].operations`, find `one_shot` at
`primary.target_index` (4). On seed 1000, `observation.calls[2]` is
call 14, wave three. The simulated publisher received **142 bytes**:
a version, a count and four 35-byte content identifiers (CIDs). It sent
**11,062 bytes**: a version and count, then four records each containing
a CID, status byte, four-byte length and 2,725 raw bytes. Compare `cids`
with `reply_items` and the two frame hashes (`request_sha256` and
`reply_sha256`). These are the actual request and response, not a
discount applied to four transfers.

The reader matches replies by CID, rejects malformed or incomplete sets
and verifies each object's bytes before parsing. Only two checked sides
of a gap prove absence. A missing page means `unavailable`. Corruption
and cancellation never earn a successful answer. Dropping the request
for the left neighbor also loses its batched sibling. The two single
retries cost 5,522 bytes together, included in the 6,705 bytes sent for
that proof. A missing or corrupt page gets no retry.

## Five development seeds

Pair by network, seed, `target_index` and [phase](./filesystem-experiment.md#pairing-the-observations).
Each schedule repeats both the trace and results; only one pass counts.
The FSX-18 primary is `costs.network_calls` on the **cold full listing**
against `parallel`. Each cell below had five verified reads. Times are
virtual p50 / p95 milliseconds, bytes and counts are per read.

| Schedule | Calls | Waves | Sent bytes | Peak bytes in flight | Direct ms | Simulated Tor ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Serial | 12 | 12 | 23,527 | 2,761 | 277.647 / 278.634 | 3626.419 / 3638.135 |
| Parallel | 12 | 5 | 23,527 | 11,044 | 123.216 / 124.814 | 1784.243 / 1795.894 |
| Batch | 5 | 5 | 23,929 | 11,204 | 122.863 / 125.144 | 1769.902 / 1806.810 |

All three made 12 `logical_lookups` and received 23,095 `raw_reply_bytes`.
Batching saved four request bytes but added 406 `reply_framing_bytes`.
Both width-four schedules staged at most 11,035 verified bytes. See
`peak_working_bytes` for reservations, not process memory. `object_attempts`
counts individual CIDs including retries. `round_trips` counts completed
payload replies, not `dependency_waves`. `wire_bytes` counts the reader's
traffic; `sent_wire_bytes` counts both senders even on interrupted calls.
Neither includes hypothetical HTTP headers.

After listing, the full listing needed no traffic. The cross-index seek
still needed five calls in parallel or four batched, both in four waves.
On each network and schedule, 70/100 cold operations verified. The other
30 were scheduled: ten unavailable, 15 corrupt and five cancelled. Their
p50 and p95 were censored and null. All 100 after-listing operations and
100 retained repeats verified, with **zero** repeat traffic. These are
development results, not protected FSX-18 evidence, a new stored format
or a production peer operation.
