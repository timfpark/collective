# Finishing a shard after a provider leaves

Run [Topic 036 T2](../../../../docs/adrs/0020-joining-bootstrap-and-network-membership.md#topic-036-separate-shard-transfer-experiment)
from the repository root. Omit `--pipeline` for the original two T1 controls.

```sh
cargo run --locked -q -p collective-sim-cli -- transfer-experiment --pipeline \
  --output "$TMPDIR/transfer.json"
```

`point_pull` requests one object at a time. `single_stream` asks for
all missing objects and pulls one at a time on the same stream.
`multi_provider` alternates missing objects in content identifier (CID)
order between two streams. After a loss it rechecks retained bytes,
finishes the surviving stream and requests only what is still missing.
All three use [shard admission](../../../collective-host/docs/external/shard.md).
Each starts fresh for every profile, schedule and seed. The command
repeats each run, checks its trace fingerprint and measurements, and
counts it **once**. Use `--seeds` for a subset of `1000..=1004`. Omit
`--output` for just the table.

## Paired inputs

The `shard_transfer` JSON report (`schema_version: 1`) contains the
[fixture](../../src/transfer/fixture.rs), `conditions` and ordered `seeds`.
Match these and each profile's source file hash, then pair by
**profile, schedule and seed**.

- `public-shard-transfer-v1` uses [draft objects](../../../../spec/formats/draft-object-v0.md)
  with SHA-256, canonical serialization, no compression or encryption.
  Leaf `i` (0 through 9) contains byte `i` repeated 16,384 times. The
  root links to all leaves in CID order and contains
  the UTF-8 `fixture.id` without a newline. Build one [draft shard](../../../../spec/formats/draft-shard-v0.md)
  with that root and no stops. Match `shard_id`, `manifest_root` and
  `entries` (CID, raw byte length and `initially_local`).
- Providers 0 and 1 both start with flushed copies. Reader 2 has only
  the verified root and pinned leaf 0. Request the other nine objects
  (147,510 raw bytes). No discovery, background replication, reader
  uploads or announcements. Each host has 192 KiB of storage and at
  most one outbound request or stream at a time in these controls. Allow
  256 KiB of wire traffic, three retries per item and 16 per admission.
- `pipeline_limits` changes only the reader's concurrency to two, one
  frame per provider. `max_in_flight_frame_bytes` is the sum of the two
  format ceilings including framing, not a storage reservation. Both
  streams share the T1 intake and retry limits. Never truncate a frame
  to a length claimed by the publisher.
- Use the [direct and simulated Tor](../../../../scenarios/profiles/README.md)
  `broadband` settings separately, limiting each host's uplink to
  256,000 bits/s in memory so departures interrupt real object bodies.
  In `uninterrupted` neither leaves. In `failover` remove provider 0 at
  2,300 ms. In `exhaustion` also remove provider 1 at 4,000 ms. These
  `departures_ms` are offsets from admission start, not progress triggers.

## Reading the results

Each `profiles.direct` or `profiles.tor` entry has `cases` with per-seed
`pairs` and a `summary` per arm. `source_loss_summary` combines the two
loss schedules only, with equal weight per attempt, not an estimate of
real-world availability.

- Start before requesting the descriptor and manifest. `elapsed_ns`
  includes circuit setup and retries. Stop at structural verification
  (the retention write before flush), or at exhaustion after rollback.
  `verified_sha256` covers all exact raw objects in manifest order.
  Only a successful flush and rechecked inventory, links, objects and
  retention record count as `durable`. `flush_completed_ns` uses the
  same start; `flush_duration_ns` is the additional time (zero in this
  memory model). A failed attempt has no completion, digest or flush.
- `unique_verified_bytes` counts newly received whole objects checked
  against CID then manifest length, once each. Only completed shards
  contribute `useful_verified_bytes`; rolled-back progress earns zero.
  Divide summed useful bytes by summed **virtual seconds**, including
  failures. `completion_fraction` divides completions by all attempts.
  The p95 is the nearest rank among verified completions, flagged
  `p95_censored` below 95% completion and `null` with `p95_empty` if none.
- `wire_bytes` counts requests, metadata and responses including framing
  once at the sender. `partial_sent_bytes` includes interrupted frames
  even on failure; `partial_received_bytes` excludes bytes still in flight.
  `duplicate_retry_bytes` counts traffic during failed **or** retried
  object pulls once, charging a stream open to its first pull. It includes
  useful replies: point pulls try the departed peer first for each new
  CID; the stream reopens once for the remainder. A failed offline dial
  costs a retry but zero bytes. `duplicate_body_bytes` isolates raw body
  bytes sent again, excluding headers.
- For `multi_provider`, `concurrent_verified_pull_ns` is the overlap of
  pulls that returned verified objects on different streams, including
  setup. `interrupted_streams` excludes departures after completion.
  `retries` counts pulls actually retried. `retry_slots_charged` includes
  a retry prevented from starting by a second loss.

## Five-seed observations

Values are **point / single stream / two providers**. Each schedule has
five attempts per arm. Retry traffic includes failures.

| Profile | Schedule | Completions | Useful B/s | p95 seconds | Failed or retried bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| Direct | Uninterrupted | 5 / 5 / 5 | 30,231 / 30,643 / 54,389 | 4.883 / 4.816 / 2.714 | 0 / 0 / 0 |
| Direct | Failover | 5 / 5 / 5 | 29,637 / 29,794 / 51,786 | 4.979 / 4.953 / 2.850 | 424,448 / 100,493 / 100,464 |
| Direct | Exhaustion | 0 / 0 / 5 | 0 / 0 / 51,786 | Empty / Empty / 2.850 | 273,448 / 116,165 / 100,464 |
| Simulated Tor | Uninterrupted | 5 / 5 / 5 | 18,450 / 20,832 / 32,931 | 8.031 / 7.117 / 4.514 | 0 / 0 / 0 |
| Simulated Tor | Failover | 5 / 5 / 5 | 16,449 / 18,024 / 20,698 | 8.989 / 8.216 / 7.139 | 722,234 / 147,149 / 147,149 |
| Simulated Tor | Exhaustion | 0 / 0 / 0 | 0 / 0 / 0 | Empty / Empty / Empty | 203,944 / 202,169 / 124,428 |

Across the two loss schedules the pipeline completed **10/10 direct**
versus 5/10 for either control. It finished before the second departure,
not after losing both sources. On **simulated Tor all three completed
5/10**. Pipelining improved useful throughput but did not improve that
completion rate or reduce failover retry bytes versus one stream.
Five seeds on one small shard with two independent uplinks do not
establish a general advantage.

These are not official pre-sharding scorecard metrics or wall times.
For T3, match public payloads, starting bytes, peers, link limits, losses
and measurement boundaries on one real rig with approved non-draft data.
Never compare its times with virtual seconds. This experiment does not
change the loopback-only preview or select a transfer policy.
