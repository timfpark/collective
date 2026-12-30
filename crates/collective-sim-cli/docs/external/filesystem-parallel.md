# Can independent page reads finish a listing sooner?

Run FSX-16 from the repository root. Only the JSON report goes to disk.
This uses the simulator, not a live network or a new wire operation.

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case parallel --seeds 1000..=1004 --output "$TMPDIR/fsx16-reads.json"
```

Both `arms[]` share one `control`: the [combined policy](./filesystem-experiment.md#combined-public-tree)
with ordered directories and anchored file indexes. Clean imports, edits,
undo and replay must agree on the root and **all reachable bytes** before
timing. Pair `profiles.direct` and `profiles.tor` separately by seed,
`target_index` and [phase](./filesystem-experiment.md#pairing-the-observations).
Each arm replays the trace and measurements without adding samples.

## What overlaps

Width one follows the original serial order. Width four issues up to four
ordinary `GetObject` calls together, then waits for that group before
starting another. The reader chooses pages from checked parent ranges,
not a saved path. A first window asks for only 32 names. A miss between
leaves needs both neighbors. A file seek uses only intersecting index
pages. Data reads stay serial.

The file repeats a 64 KiB part 32 times and ends with 64 different bytes.
The full read reopens that citation after undo. Repeated index and data
objects cost one fetch each, not one per occurrence. Every occurrence
still contributes its bytes in order.

Each arm has the same 64 MiB reader cache and 20 MiB scheduler limit.
Reserve the full 4 MiB response cap per admitted lookup plus the actual
bytes waiting for the reader from earlier groups. This is a bound on
pending raw pages, not process memory or the size of the answer.

## Read the measurements

`primary` selects the cold (`one_shot`) **complete 257-name listing**.
Use `observation.latency_ns` for verified virtual elapsed time. Failures
have null latency but still cost time and traffic. Read the verified
counts and censor flags beside p50 and p95.

- `reader_cids` follows the reader, `lookup_cids` records host admissions
  including cache hits, and `completion_cids` records their finish order.
  `requested_cids` and `calls` follow the simulator, including retries.
  `logical_lookups`, `network_calls` and `round_trips` (payload replies)
  are distinct. `dependency_waves` adds the longest chain of attempts
  per group. A local group adds zero. **Use calls, not waves, for request
  limits.**
- `peak_requests_in_flight` and `peak_bytes_in_flight` count overlapping
  calls and their actual sender bytes. `issued_at_end` counts starts
  through a call's finish, including ties. `peak_working_bytes` includes
  reservations. None of these peaks is a sum across reads.
- `wire_bytes` counts reader TX and RX. `sent_wire_bytes` counts both
  senders, including replies cancelled in transit. `useful_reply_bytes`
  credits distinct verified raw inputs only for a complete answer.
  `extra_bytes` is the rest of the sender bill. `useful_bytes` counts
  file output, including repeats. `extra_payload_bytes` counts fetched
  content beyond that output.
- The cold faults withhold or corrupt a proof or index sibling, corrupt
  the file tail, interrupt a live proof after 1 ms, and drop the left
  neighbor's first attempt. Only the drop gets a retry. Check
  `cancelled_cids`, `late_replies` and `late_bytes` (sent after cancellation).
  A failed proof is never a miss. The separate browsing session gets
  intact bytes. Every `repeat` must verify with zero peer traffic.

## Five development seeds

Cold p50 / p95 in milliseconds, five verified completions per cell:

| Operation | Direct width 1 | Direct width 4 | Simulated Tor width 1 | Simulated Tor width 4 |
| --- | ---: | ---: | ---: | ---: |
| All 257 names | 277.647 / 278.634 | 123.216 / 124.814 | 3626.419 / 3638.135 | 1784.243 / 1795.894 |
| First 32 | 67.571 / 68.578 | 67.536 / 69.446 | 1239.916 / 1249.156 | 1242.892 / 1251.455 |
| Seek across siblings | 168.234 / 169.103 | 146.144 / 147.242 | 2046.555 / 2072.153 | 1779.996 / 1810.071 |

The complete listing took **12 calls and 23,527 bytes** either way.
Width four reduced 12 dependent waves to five but raised peak in-flight
bytes from 2,761 to 11,044. After listing, the same listing needed no
traffic. The one-object controls had identical timings. These are
development results, not a change to the [FSX-13 verdict](../../../../scorecard/records/fsx-13/README.md)
or a protected FSX-18 evaluation.
