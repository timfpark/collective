# Can two homes keep Sam's personal web?

**Both targets fit initially. Losing Sam's server makes both targets
impossible for video.** Maya can still have two copies, but both are in one home.
This opt-in trial (HE-11) uses only synthetic payloads, in-memory hosts
and simulated links. It does not run in the scorecard, change replication
or measure anyone's files, private sharing or reciprocal backups.
For actual file opens and the upload cost to each home, use the separate
[verified path report](#verify-file-access-across-two-homes).

## Reproduce

From the repository root, run the five development seeds twice:

```sh
dir=$(mktemp -d "$TMPDIR/he11.XXXXXX")
for pass in first replay; do
  cargo run --release --locked -q -p collective-sim-cli -- \
    personal-web-experiment --output "$dir/$pass.json"
done
cmp "$dir/first.json" "$dir/replay.json"
shasum -a 256 "$dir/first.json"
```

Use `--seeds 1000` for one pair of policies. Only distinct seeds in
`1000..=1004` are accepted. Omit `--output` for replay hashes only.
Each invocation checks fresh passes, including traces and bills. Each
simulation has a one-million-step limit. The compact report is capped
at 16 MiB. No Holdout or live network.

## What fits

The [v1 fixture](../../src/hosting/personal_web/workload.rs) uses decimal
units (KB = 1,000 B, MB = 1,000 KB, GB = 1,000 MB, TB = 1,000 GB).
Day 0 starts Monday at midnight. Day 0, Sundays and days 27-29 have
reads but no changes. Offers arrive at 19:00 on weekdays and noon on
weekends. Starting the day after a collection first changes, one of
its reads each day requests older content.

| Collection | Initially | Changes at midnight | Reads per weekday / weekend day | Bytes per read |
| --- | ---: | --- | ---: | ---: |
| Blog | 100 MB | Revise 4 KB each writing day | 12 / 6 | 40 KB |
| Photos | 100 GB | Add 80 MB and delete 8 MB on Saturdays | 4 / 24 | 4 MB |
| Video | 1 TB | Import 20 GB on day 12 | 1 / 2 | 500 MB |
| Music | 250 GB | Add 50 MB on day 5 | 6 / 12 | 10 MB |
| Documents | 10 GB | Revise eight 20 KB blocks each writing day | 20 / 4 | 100 KB |

Keep every edition until day 30 starts. Unchanged blocks count once per disk.
Assume distinct new blocks, no compression and no sharing across
collections. Deletions remove live bytes but not history. From
1,360,100,000,000 B initially, the final live payload is 1,380,438,000,000 B;
retaining the old bytes too takes **1,380,473,772,000 B** per copy.

**Earlier result:** [HE-08](./population-experiment.md#synthetic-population-v1)
separated awake time from reachable and verified service. Extend its
hours to these physical disks. Both of Maya's disks volunteer only the
listed capacity. A pin requires a copy on the named local disk.

| Home | Device | Payload capacity | Pins | Normal hours |
| --- | --- | ---: | --- | --- |
| Sam | Laptop | 32 GB | Blog, documents | 18:00-23:00, weekends 10:00-23:00 |
| Sam | Desktop | 450 GB | Photos, music | Weekdays 08:00-17:00 |
| Sam | Server | 1,300 GB | Video | Continuous |
| Maya | Partner A | 1,200 GB | None | Continuous |
| Maya | Partner B | 1,500 GB | None | Continuous |

Reserve each **whole retained collection** at its peak size, jointly
across all five. Require two or three distinct devices **and both
homes** per collection. Try collections in table order. Number disks
from bit zero in the second table's order and try sets in ascending
numeric order. Backtrack if later collections cannot fit. Do not lower
the objective or split a collection across disks.

All four 30-day windows start with the original payloads in place.
The laptop is away on days 9-11. `normal` has no other absence.
`partner_offline` takes A offline on days 10-12. `device_loss` destroys
the server at the start of day 27; `home_loss` destroys all three Sam
disks instead. Recheck feasibility on survivors without installing a
replacement. Losing the server leaves no Sam disk big enough for
1,020 GB of video. Losing either a disk or a home removes its space;
sleep never does.

These are **exact schedule calculations**, not simulated transfers.
At each change an external workload supplies the new payload. Count
an assigned disk as current at its first awake instant, with no transfer
delay. While asleep it keeps its previous bytes but cannot cover a
new edition. Accessibility also requires an open route from an always-on
reader with Sam's link capabilities. A possible read is not a verified read.

| Target | Sam, used B at normal close | Maya, used B at normal close | Offers without a route during `partner_offline` |
| --- | ---: | ---: | ---: |
| 2 | 1,380,473,772,000 | 1,380,473,772,000 | 96 of 1,330 |
| 3 | 1,640,627,544,000 | 2,500,793,772,000 | 64 of 1,330 |

## What ran

**Earlier result:** [HE-10](./scale-experiment.md#where-the-model-fails)
missed queue wait limits and reversed the ordering on both direct and
simulated Tor links. It did not calibrate mixed links. **Do not scale
the measured bytes or times below into monthly bills.**

Run each [profile](../../../../scenarios/profiles/README.md) separately.
`direct` and `tor` use broadband. On `dual`, Sam uses dual-capable
fiber, A uses Tor only and B uses direct only. The same generated
inputs, reads and failures run on each. Generic draft DAGs (graphs of
content-addressed objects) use the [deterministic leaf generator](../../src/dag_workload.rs).
Collection names and intended answers stay in the driver.

- **Sampled reads:** Extend [HE-10's sparse trial](./scale-experiment.md#what-actually-ran-at-scale).
  At each initial size, read the first, last and one seeded interior
  leaf in each half, 15 minutes apart, by known identifier. Generate
  only those four leaves. Use an 8 MiB source and no reader cache.
  The 20 requests verified 1,996,000 B per profile and seed, not a
  whole archive or even its root.
- **Bounded device loss:** Give each disk 256,000 B. Write two-leaf
  graphs on the pinned devices. Alternate primary backups A/B in
  collection order, using both at three copies. Append a leaf for music
  and video; replace one for the others. Pin both roots. Pull by visible
  links, flush and verify. Check current roots with `HasObject`. Read
  both answers remotely without caching. Lose the laptop, try it once
  for each lost pin, restore both editions of blog and documents on the
  server from A, and read them again. Count **14 verified paths of 16**
  including seven older paths. Both unreachable attempts stay in the bill.

Across the five seeds, these are community bytes sent (received bytes
matched) and median virtual nanoseconds from laptop loss to both
collections regaining the target. They describe only the small graphs.

| Profile | Sent B, 2 copies | Sent B, 3 copies | Restore ns, 2 copies | Restore ns, 3 copies |
| --- | ---: | ---: | ---: | ---: |
| Direct | 179,255 | 275,904 | 313,853,072 | 314,324,072 |
| Simulated Tor | 179,255 | 275,904 | 4,151,415,072 | 4,143,770,072 |
| Mixed | 179,255 | 275,904 | 2,697,255,790 | 2,704,537,790 |

## JSON contract for HE-20 and HE-21

Use `kind: personal_web_experiment`, `schema_version: 1`. Keep integer
counters lossless, including 128-bit byte-nanoseconds. The input,
paired schedule and replay hashes cover compact sorted-key JSON without
the trailing newline. `link_profile_sha256` covers original file bytes.
Inner schedule and trace fingerprints cover ordered events.

1. Key by `input_sha256` of `inputs`, `profiles.<name>` and its link
   hash, `runs[].seed`, then `result.policies.copies_2` or `copies_3`.
   `paired_schedule_sha256` must match across profiles for that seed.
   `replay_sha256` covers `result`. `sampled_reads` is a separate,
   policy-independent result with sampled ordinals and both interfaces.
2. Select `months.<window>.inventory` or `bounded_device_loss`. Read
   `accounting.devices`, `accounting.households.sam` / `.maya` and
   `accounting.community`. Each has capacity and spare bytes at close,
   `collections.<name>` and `aggregate`. Join logical and retained sizes
   from `inputs.collections.<name>.payload` or the small run's `payload`.
   Do not add household rows to their devices or sum peaks. `durable_byte_ns`
   integrates used bytes over `accounting.duration_ns`: scheduled payload
   only for months; actual flushed objects and pins for small runs.
3. `coverage` reports distinct durable and accessible copies and homes.
   `aggregate` takes the minimum across collections at each instant.
   Intervals are half-open. Coverage starts after both editions are
   placed in the small trial. `outage_ns` and `single_copy_ns` count zero
   and exactly one copy. Deficits end only when both targets hold.
   `restored_ns: null` with `censored: true` means still short at the cut.
   Failed placements have a null assignment and a reason.
4. `service.status: exact` gives measured `value.phases` with TX/RX bytes
   for `initial_sync`, `reads`, `edits`, `maintenance` and `recovery`.
   Verified availability is `(verified_new + verified_older) / read_attempts`
   on the caller; no rate for zero attempts. Monthly service is
   `unsupported` with null value and the HE-10 reason, including aggregates.
   `monthly_whole_graph` names the missing measures. `whole_graph_projection`
   stays null. Reserve `calibrated_estimate` for validated bounds; none
   qualify here. Never replace missing evidence with zero or a sample.

## Verify file access across two homes

**A readable video range need not have a complete backup on either
disk.** The opt-in `personal-web-v1` [advisory report](./reports.md#opt-in-product-evidence)
uses the [generated files and edits](./filesystem-experiment.md#personal-web)
on the bounded HE-11 devices, not the monthly sizes or sampled leaves.
From the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/web-access.XXXXXX")
cargo run --locked --release -q -p collective-sim-cli -- \
  product-evidence collect --case personal-web-v1 --suite pr_smoke \
  --output "$dir/access.json"
cargo run --locked --release -q -p collective-sim-cli -- \
  product-evidence validate --case personal-web-v1 --suite pr_smoke \
  --candidate "$dir/access.json"
```

`pr_smoke` uses `personal-web-tiny` and five ordered seeds (`1000..=1004`)
on direct and simulated Tor links. For the larger run, use `nightly` in
both commands with a fresh file. It uses `personal-web`, a second video
seek, 20 public Full seeds (`10000..=10019`) and a separate `dual` result.
Each simulation stops at 180 virtual seconds with a million-step cap.
Replays must match the entire observation and trace but never add samples.
No Holdout, live peers, private backup, physical durability or monthly
projection. Neither command changes the Stage 2 gate.

Read `observations[].personal_web` on each `file_read_success_rate` row.
`join` identifies the revision, workload, link profile, seed, placement
and window. Other measures point to the same `run_sha256`. Match
`run.reads[].key.request_index` to `schedule.questions` for the citation,
path, byte range and expected answer. Compare like phases and cohorts.
These are real reads of public draft objects in memory.

- **Offline:** The laptop sleeps from 10 to 40 seconds. Wake it without
  a route, correct `2025` to `2026` and open both posts. All offline
  operations must send zero requests. The album directory proves that
  `cover.jpg` is absent. A listed photo and the two parts needed for a
  64 KiB video seek are unavailable. `run.budget_control` shows the
  256,000-byte laptop rejecting even one missing 1 MiB data object.
- **Reconnected:** Pull and flush the correction. The desktop keeps the
  other blog copy in `sam_device_loss`; partner A does so in both
  `two_homes` cases. The server and partner disks have 4 MiB each
  (32 MiB in the larger run) for the actual media. The desktop keeps
  its 256,000-byte budget. Two complete blog copies count as **one site**
  in Sam's home, **two sites** across homes.
- **Loss at 120 seconds:** Lose the laptop or, in a separate run, all
  three of Sam's disks. After laptop loss the server pulls both blog
  editions. `diagnostics.blog_recovery` keeps the one-second deadline
  separate from `late_restored_ns`. Losing the home leaves no second
  site: the deficit remains open at the cutoff. Reread at 150 seconds.

After home loss, look at the first video seek. `holders_by_lookup`
lists the flushed disks for each required object in proof order. Maya's
disks together have the edition (`edition_in_union`), but neither has
all of it (`complete_edition_disks` is empty). On direct and Tor, B can
fetch from A. On `dual`, B only speaks direct and A only speaks Tor.
The bytes survive but B cannot open the video. The photo itself is gone
on every profile. Neither failure proves a name absent.

In the tiny case, 10 of 12 file opens verify on the device-loss
schedule and 9 of 12 on the home-loss schedule. The three absence
proofs are separate. `diagnostics.openings` follows `run.reads` order.
Only verified remote opens have a latency and contribute useful bytes
to amplification. Keep failed requests and bytes in the bill and all
file attempts in the censoring check. A lower bill is not a gain if
fewer reads finish.

Use `diagnostics.placement.devices` order for each `[tx, rx]` pair and
capacity-adjusted share. Count bytes once at the sender. The
[fairness calculation](./fairness-experiment.md#score-fairness-by-cohort)
uses each operation's actual window; no traffic means no share. The
ranked rows use the whole 180 seconds, including sleep, departure, sync
and repair. Rank by home only after dividing each contributor's traffic
share by its share of available community upload capacity.
