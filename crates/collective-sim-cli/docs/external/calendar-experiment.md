# Replaying 90 days of availability

Is a desktop away for the weekend or gone for good? A reader cannot
tell from a failed request. This opt-in experiment gives the reader
the same contacts throughout, including after a disk is lost. It uses
synthetic data and simulated links only. It does not choose a failure
detector, change replication or run in PR Smoke.
To compare shared failures across different kinds of computers, use
the [population experiment](./population-experiment.md).

From the repository root, run the default seed (`10000`) in two parts:

```sh
dir=$(mktemp -d "$TMPDIR/calendar.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- calendar-experiment \
  --run-dir "$dir" --partition 1/2
cargo run --locked -q -p collective-sim-cli -- calendar-experiment \
  --run-dir "$dir" --partition 2/2
cargo run --locked -q -p collective-sim-cli -- calendar-experiment \
  --run-dir "$dir" --check
```

For a larger run, pass the same `--seeds` list on every invocation.
Choose up to 20 distinct seeds from `10000..=10019`. One pair is a
primary run and an exact replay of the same scenario, profile and seed.
`--partition I/N` selects one of `N` nonempty slices, numbered from 1,
in ascending seed order, direct then simulated Tor. Run one slice at
a time in a dedicated directory. Omit the flag to finish all pairs.

## Resume and verify

Repeat the command after an interruption. The runner skips completed
pairs and starts any unfinished pair from time zero. A `.partial` file
is never a checkpoint. Only a complete set produces `manifest.json`.
Keep the per-pair JSON files with it. `--check` validates the set without
running simulations. Missing, damaged, duplicate or mismatched records
fail verification. Use a new directory after changing the executable,
profiles or seed list. The hashes check consistency, not authorship.

## Read the results

The [calendar](../../src/runner/lifecycle/calendar/schedule.rs) starts on
a synthetic Monday at 00:00. A weekday desktop normally sleeps from
Friday 17:00 until Monday 08:00. It also misses a Monday, works an extra
Saturday hour and takes a vacation. A laptop changes its hours halfway
through the trial. A third device keeps irregular hours. A server loses
its disk at noon. Network outages can span a wake or affect several
devices at once.

Every six hours a reader requests one pinned object from each device.
`periods` counts verified replies, unreachable peers and timeouts
separately for warmup (day 0), training (days 1–27) and scoring
(days 28–89). Each period reports bytes sent and received across all
interfaces. The totals include warmup. `observations_sha256` covers
only the reader's weekly phase, peer and outcome in order. For a given
seed, `schedule_sha256` must match across profiles. `trace_sha256`
also covers the simulated traffic, so those hashes can differ.
