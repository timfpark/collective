# When can a reader reach three independent copies?

Two names for a home server do not give you two disks. Two computers
on the same power supply may disappear together. This opt-in trial
compares ten cases on the same eight simulated disks. The hours, odds
and budgets are **invented test inputs**, not a study of people's
habits. No live traffic, user data, repair policy or scorecard change.

From the repository root, compare two independent runs:

```sh
dir=$(mktemp -d "$TMPDIR/population.XXXXXX")
for pass in first replay; do
  cargo run --locked -q -p collective-sim-cli -- population-experiment \
    --seeds 1000 --output "$dir/$pass.json"
done
cmp "$dir/first.json" "$dir/replay.json"
```

Omit `--seeds` for all five seeds (`1000..=1004`). Each case runs twice
per seed on each [link profile](../../../../scenarios/profiles/README.md).
A mismatch fails the command. Omit `--output` for replay hashes alone.

## Synthetic population v1

Day 0 starts on Monday at 00:00. End times are exclusive. Each disk
starts with the same flushed, pinned object with a 1 KiB payload.
The [fixture](../../src/runner/lifecycle/calendar/population/fixture.rs)
sets local hours, link, inbound mode and capacity separately. By default
the link profile supplies inbound reachability.

| Cohort | Normal hours | Link | Budget |
| --- | --- | --- | --- |
| Home server, two contacts | Continuous | Broadband | 256 KiB |
| Weekday desktop and matched desktop | 08:00-17:00 weekdays | Broadband | 64 KiB each |
| Laptop | 18:00-23:00 weekdays, 10:00-23:00 weekends | NAT broadband | 32 KiB |
| Phone | 45 minutes each around 06:00, 12:00 and 18:00; starts vary uniformly by up to 90 minutes either way | Mobile | 8 KiB |
| Institutional server | Continuous | Fiber | 1 MiB |
| Irregular volunteer | Joins day 35. Each day has a 2/3 chance of a session starting at a random minute and lasting 60-539 minutes | Broadband | 32 KiB |
| Rural host | 06:00-22:00 daily | Broadband with 512,000 bit/s upload | 4 KiB |

`normal` includes a rural link outage each Wednesday from 11:00 to
13:00. Each other case changes only the following:

| Case | Difference from normal |
| --- | --- |
| `no_outage` | Remove the Wednesday cut, not ordinary sleep. |
| `holiday` | Both desktops miss days 35-41. |
| `changed_routine` | From day 28 the matched desktop works 17:00-02:00. Both desktops still run 24,300 scoring minutes each, but their overlap falls from 24,300 minutes to zero. |
| `household_outage` | Home server and laptop lose power for 48 hours from day 49 at 18:00. |
| `isp_outage` | Cut network access for that household and the rural host for the same 48 hours. Leave power alone. |
| `asymmetric_partition` | Cut only the home server's return path to the reader for those 48 hours. |
| `silent_loss` | Destroy the institutional disk on day 50 at noon. The reader keeps trying. |
| `explicit_withdrawal` | At the same instant stop serving and remove the contact. Keep the local pin. |
| `second_failure` | Lose the institutional disk during the household power outage. |

## Read the report

`controls` fixes the data, budgets and three-domain target. A broadband
reader has one read opportunity per contact every six hours. It skips
unlisted contacts and samples the phone only every third round. Neither
gap counts as a failed read. Each attempt requests and verifies the
object without a cache or retries.

In `runs[].result.periods`, `learning` covers days 0-27. `cold_start`
is day 0 **within** learning. Add only learning and `scoring` (days
28-89) for total interface bytes. `observations` reports sent and
received bytes separately. A strict majority of earlier verified replies
at the same minute of the week predicts success for that contact.
Freeze the counts at day 28. `no_history` means no prediction, including
for the late volunteer. Predictions never change the requests.

Compare the cohorts' `awake_minutes` with `reachable_minutes` (both
directions open), then `verified` replies. A possible route does not
guarantee delivery. The overlap maps count minutes together. Transitions
count state changes, not initialization. `spare_byte_minutes` integrates
free space after the pin while reachable. `available_upload_bytes` is
the access-link ceiling during those minutes, not achieved throughput.
`target_met_minutes` counts at most one copy per disk and one per shared
power supply (home and laptop) or operator (both desktops).

For a seed, `demand_sha256` must match across cases and profiles.
`schedule_sha256` must match across profiles within each case.
`replay_sha256` covers the compact canonical `result`, including the
simulation trace and observation hashes. For example, in `normal` at
seed 1000 the laptop is awake for 26,760 scoring minutes in both runs.
Network address translation (NAT) blocks direct inbound calls. The
simulated Tor profile allows them:

| Profile | Reachable minutes | Verified of 248 | Learning bytes sent | Replay SHA-256 |
| --- | ---: | ---: | ---: | --- |
| Direct | 0 | 0 | 499,320 | `a00b12fbf36dc20d56eff5d29cb011cbcb5d3991389a7d6c02570596385730a8` |
| Simulated Tor | 26,760 | 79 | 546,405 | `1394a05586bcbe6106b77004eb075377518d3a9c624165f85595715717957de5` |

The byte counts cover **all** contacts. These examples are not baselines.

**Follow-up:** [HE-18](./coordination-experiment.md#why-test-this-race)
extends the matched and shifted office cases with competing repairs
around the campus disk loss. The original population trial only reads.

**Follow-up:** [HE-11](./personal-web-experiment.md#what-fits)
extends the weekday, weekend and continuous schedules to five disks in
two homes. A sleeping backup still occupies space even when it cannot
answer reads or take an update.
