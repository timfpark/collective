# Catching up after weeks away

**Maya reached Publication 91 without downloading the 89 intervening
trees.** She still had to verify the public history. Jo reopened
Publication 1 without sending a request. Neither local saves nor missed
notices changed what the readers had to fetch.

Run this [ADR 0037 experiment](../../../../docs/adrs/0037-fixed-and-following-readers.md#measure-a-long-absence)
from the repository root. Omit `--output` for just the verdicts. Keep
the raw report temporary and use a new filename for each run.

```sh
cargo run --locked --release -q -p collective-sim-cli -- \
  catch-up-experiment --output "$TMPDIR/catch-up.json"
```

This is advisory simulation evidence. It adds no command to `collective`,
archive mode, subscription service, network permission or scorecard floor.
Do not pass this report to `compare` or use it to enable updates.

## What the readers know

All three start with the same verified, independently pinned P1. They
[sleep](./calendar-experiment.md) for one or 90 days, missing 1, 4 or
90 publications. Sam corrects the [generated post](./filesystem-experiment.md#personal-web),
adds a heading and undoes edits. From P3 a numbered heading distinguishes
repeated corrections. Repeat with zero and two [private saves](./publication-experiment.md)
before P2. Their objects, notes and identifiers must stay off the wire.

On return each reader opens `posts/hello-world.html` once:

- `fixed` reads P1 locally. Its citation never moves.
- `follow` checks the signed update and its ancestry, then fetches only
  the latest directory and missing objects on the path to the post.
- `every` verifies the same evidence and fetches every missed public tree
  in order before opening the post. This is a reference cost, not a
  request to keep an archive.

The publisher offers evidence separately from file trees. A policy change
and refresh of P1 do not count as publications. Both updating readers
verify the new policy, signatures, predecessor hashes and public commit
parents back to P1. The draft head lacks a signed publication number.
Count verified commit successors, not head positions or local saves.

## Paired results

The primary test requires both updating readers to reach the current
page on all 20 seeds (`10000..=10019`) after 90 days and 90 releases,
all available. Require median paired savings of at least 5% of `every`'s
median sender bytes, a 95% paired bootstrap interval below zero for
`follow` minus `every` and two-sided Wilcoxon p < 0.05 in that direction.
Each history and seed runs twice from scratch. Neither the second history
nor replay adds samples. Never pool profiles.

| Profile | Reader | Current | Requests | Sender bytes | Median seconds to usable root | Verified page p50 / p95 seconds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Direct | `follow` | 20/20 | 187 | 49,380 | 4.064 | 4.133 / 4.153 |
| Direct | `every` | 20/20 | 544 | 841,163 | 12.422 | 12.422 / 12.445 |
| Simulated Tor | `follow` | 20/20 | 187 | 49,380 | 49.173 | 49.967 / 50.115 |
| Simulated Tor | `every` | 20/20 | 544 | 841,163 | 145.003 | 145.003 / 145.266 |

**Following met the wire criterion on each profile:** 94.13% savings,
median difference -791,783 bytes, interval [-791,783, -791,783],
p = 0.00000191. Jitter varied time, not message sizes. After just one
missed publication the 71-byte saving missed the 5% threshold on both
profiles (`NOISE`, inconclusive). Times are descriptive, not CPU or
disk measurements. A local read takes zero virtual seconds.

With four missed releases in 90 days, withholding P2's tree still let
Maya read P5 on every seed. `every` stopped at P2 on every seed.
Withholding the latest root, a signed predecessor or the new policy
blocked both readers. So did an expired or conflicting head, a bad
signature or corrupt root. They read P1, not the current page. These
comparisons are `NOT_APPLICABLE`, never cheaper wins. Dropping the first
root request cost a timeout and one retry. A paused P1 read resumed on
P1 even after a new read selected P5.

## Reading the report

Match `build`, `policy_sha256`, `link_profiles_sha256` and each case's
`workload_sha256`. The ordered inputs include the private controls;
only the driver knows the answer. In `profiles[]`, each arm lists its
ordered requests once. `runs[]` gives the individual observations.

- `ttfp_ns` starts at foreground use and ends at the verified intended
  page. `fallback_page_ns` records an older answer instead. Below 50%
  or 95% success the corresponding percentile is censored and `null`.
  `latest_usable_ns` ends at selection, not receipt of the signed head.
- `wire_bytes` adds [sender charges](./traffic-experiment.md#two-ways-to-count)
  for `metadata` (authority, heads and commits) and `content` (file
  trees, including directories). Failure, retry and unavailable charges
  overlap those totals. Never add them again. No redirects or dual route.
- `reused_bytes` counts previously held tree bytes once per walk and
  verified P1 path bytes once per use. `peak_temporary_bytes` measures
  logical reader buffers, not allocator overhead. `retained_bytes` includes
  cache and metadata. Even flushed bytes are not a new offline promise.

**Implementation gap:** 183 of Maya's 187 calls and 40,460 bytes were
proof work. Bound and resume that work on use. Before following can
ship, check signed numbering, authenticated sessions, late replies,
restart and rolling pin replacement [separately](../../../../docs/adrs/0037-fixed-and-following-readers.md#implementation-handoff).
This trial uses test signatures, one rotation and simulated stores only.
