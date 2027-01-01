# Compare browsing a mounted snapshot with the verified reader

**Native result: inconclusive, pending human verification.** This opt-in
[ADR 0042 companion](../../../../docs/adrs/0042-read-only-snapshot-mounts.md#paired-browsing-experiment)
is not authorization to mount, a release gate or a scorecard change.
It has no live peers. Keep the plan and reports in a disposable private
temporary directory. Use unused filenames and the same checkout and
binaries throughout. Never commit raw reports.

## Check without a driver

From the repository root on Linux or macOS:

```sh
cargo run -q --locked -p collective-sim-cli -- mount-benchmark plan \
  --case personal-web-tiny --output "$TMPDIR/tiny-plan.json"
cargo run -q --locked -p collective-cli --features mount-trial \
  --example mount-trial -- --check-reader \
  "$TMPDIR/tiny-plan.json" "$TMPDIR/tiny-raw.json"
cargo run -q --locked -p collective-sim-cli -- mount-benchmark score \
  --case personal-web-tiny --input "$TMPDIR/tiny-raw.json" \
  --output "$TMPDIR/tiny-score.json"
```

`--check-reader` runs the actual control once, not a simulated mount.
Neither this check nor the tiny fixture can qualify. With no native
report, use `score --case personal-web --output "$TMPDIR/pending.json"`
without `--input` to record the missing evidence.

The version 1 plan freezes the [personal web](./filesystem-experiment.md#personal-web)
before timing. Compare `trial.fixture_sha256` with the simulation's
`fixture_sha256`. `trial_sha256` also covers the checked roots, reachable
byte digests, synthetic recipes, policy and ordered visits. The runner
accepts only the two reviewed plans. No input tree, user files or
serialized draft objects. The 257-name and 257-part checkpoints stay
unsupported. Network seeds and simulated host budgets describe the
original fixture, not independent machine samples or a larger cache.

## Separately authorized Linux trial

Stop unless the [operator requirements and recovery procedure](../../../collective-mount/docs/external/README.md)
are satisfied, including separate human approval and a disposable Ubuntu
24.04 LTS x86-64 desktop with Linux 6.8. Require existing FUSE 3 access,
reviewed locked `fuser` 0.23.0, `findmnt`, `fincore`, GNU coreutils,
Python 3 and a disposable GNOME profile. No installations, elevation,
personal data, policy changes or privileged cache flushes. Agree how to
observe indexing, application memory, traffic and listeners beforehand.

Build only, with the pinned compiler and a clean checkout:

```sh
cargo build --locked --offline --release -p collective-sim-cli --target-dir target
cargo build --locked --offline --release -p collective-cli --target-dir target \
  --features mount-trial --example mount-trial
target/release/collective-sim-cli mount-benchmark plan \
  --case personal-web --output "$TMPDIR/web-plan.json"
```

Only on that authorized machine, run the foreground owner:

```sh
target/release/examples/mount-trial --run-approved-benchmark \
  "$TMPDIR/web-plan.json" "$TMPDIR/web-raw.json"
```

Review the owner, mount point, roots, mode, limits and lifetime **at
every attach**. Only `y` at the foreground terminal agrees. No blanket
approval. Declining stops the sequence. Never proceed past uncertain
cleanup. Check the recorded mount ID and original directory before
[recovery](../../../collective-mount/docs/external/README.md#cleanup-and-recovery).

The first, untimed view checks `ls`, `stat`, `cat`, `dd` including EOF,
read-only memory mappings, write denial, rename, a root change while a
file is open, invalidation and leave. Use terminal B for the prompted
interruption. Confirm the approved second-account, busy, interrupted
owner and stale mapping checks only if actually observed. Browse
`photos/photos/coast` in GNOME Files and read
`web/blog/posts/hello-world.html` in GNOME Text Editor without saving.
Close each application. For each, enter `pass` followed by counts of
metadata probes, thumbnails, indexing and attempted writes, then peak
resident memory in KiB. Include activity invisible to FUSE. Use `fail`
for a violation or `pending` for an unknown outcome or count.

Expect 20 pairs per visit, reader first on even zero-based repetitions,
mount first on odd ones. The full plan has 247 visits per repetition,
so **4,940 individually approved measurement mounts** plus the task view.
Use the final prompt to record traffic and listener observations for the
whole run. After verified removal, score even an interrupted report:

```sh
target/release/collective-sim-cli mount-benchmark score --case personal-web \
  --input "$TMPDIR/web-raw.json" --output "$TMPDIR/web-score.json"
```

## Interpret the comparison

The scorer regenerates the plan. Match the revision, executable and
lockfile digests, exact tool versions, `trial.policy_sha256`, visits,
roots, cache traces and oracle answers. Inspect `validation_error`,
`rejections`, `pending_human_verification` and `stop`. Invalid evidence
or a veto exits nonzero. Only complete matched native evidence on the
full fixture can be `eligible`. A veto still rejects an incomplete run.
Reports are operator observations, not authenticated hardware attestations.

- Each arm has its own process, in-memory source and 16 MiB evictable
  reader cache. `one_shot` and `cold_list` separately evict the joined
  root and start on new mounts. These are cold **view** caches, not cold
  disk. Host buffering may remain. `after_listing` warms only the parent;
  `repeat` keeps verified pages and requires zero source requests. The
  offline visit checks a cached root and an unavailable post.
- `arms[].steps` measures lookup through caller delivery, not startup,
  setup, join, consent, attach, oracle comparison or teardown. Inspect
  first byte, first window, completion, process CPU and peak resident
  set size (RSS). RSS includes setup, source and caller; source bytes,
  caller buffer capacity, GUI peaks and post-visit `fincore` page residency
  are separate observations, not amounts to add. External FUSE calls
  stay in totals and separate background counts. No program-name guesses.
- Wire cost is **modeled** encoded `GetObject` requests and raw replies,
  including failed and prefetched attempts. Only a dropped first attempt
  retries once. Credit bytes only on complete verified answers. Compare
  music playback, prefix and video with read-ahead off and on. All data
  misses with read-ahead on consume prefetch budget, not just extra parts.
- Use nearest-rank median, p95 and min/max separately by operation,
  checkpoint, phase and read-ahead. The primary is the p95 of **paired**
  extra first-byte time on the cold original post, at most 50 ms. Apply
  [all predeclared limits](../../../../docs/adrs/0042-read-only-snapshot-mounts.md#paired-browsing-experiment),
  without averaging away a costly operation. Apply the 1.1 cold music
  wire ratio to sequential `music_playback`, the single-part 17x bound
  (one 1 MiB part plus framing) to the 64 KiB `music_prefix` range read,
  and the two-part 33x bound to 64 KiB video seeks, all with zero extra
  source requests over the matched reader. No combining with direct or
  simulated Tor results, Holdout tuning, stage activation or rollout.
