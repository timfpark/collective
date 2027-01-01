# HE-06: Which hosting costs warrant an experiment?

This [development screen](https://github.com/timfpark/collective/issues/454)
measures the existing whole-graph hosts in memory. It is not a scorecard
milestone, a Full run, a protocol change or evidence of savings.

## What counts

**Earlier result:** [HE-04](../../../crates/collective-sim-cli/docs/external/repair-experiment.md#read-the-bill)
separates local decisions from actual copies. Extend that join through
retirement. A failed probe does **not** establish permanent loss. Only
the scorer sees disk contents, shared sites and future returns.

**Earlier result:** [HE-05](../../../crates/collective-sim-cli/docs/external/sensitivity-experiment.md)
found that changing a timer could leave less on disk by failing work.
Extend the accounting to post-return storage. Keep its 440-second timer
controls separate, with no daily rates or mixed-network estimate.

| Source | Charge in this report |
| --- | --- |
| [HE-01 traffic](../../../crates/collective-sim-cli/docs/external/traffic-experiment.md) | Honest bytes sent **plus** received. Join both ends by attempt ID. Cut increments at warmup. Read, initial placement, edit and maintenance partition the bill. Operations partition it again. |
| [HE-02 storage](../../../crates/collective-sim-cli/docs/external/storage-experiment.md) | Integrate current content, older active content, framing and links, local records and unreclaimed retired objects. Pins and volunteer commitments overlap. Reject unknown charges. |
| [HE-03 replicas](../../../crates/collective-sim-cli/docs/external/replica-experiment.md) | Count each distinct required object once at its encoded length. Active object time equals three copies minus deficits plus surplus. Allocate slots to pins first, ordinary copies next and unpinned volunteers last. A sleeping copy counts. |
| HE-04 repairs | Count a residence from verified flush, not receipt. Reassign extra slots when holdings change. Only a real departure gap gets loss-recovery credit, not a whole repair window. End the requirement at retirement, not the end of logical grace. |

### Matched design

The [fixture](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/fixture.rs)
uses the [Smoke](../../../scenarios/smoke/stage2-edits-and-departures.json)
20 hosts, 10 MiB budgets, disabled caches and eight-leaf public tree.
Use the 30-minute warmup, 18-hour window and three-hour check interval
of [the three-copy reference](../../../scenarios/full/full-correlated-failure.json),
not its hosts or demand. Pin disks 0 and 2. They and 4, 6 and 7 reconcile;
2 also volunteers for tracked roots. Discover by polling, with initial
jitter up to 15 minutes, not by announcing the initial root. This leaves
one copy to synchronize. Spread the same 35 cold reads per seed by
multiplying offsets from warmup by 600. All precede the edit.

| Workload | Change from paired control, hours since warmup |
| --- | --- |
| `no-event` | 8 KiB leaves. No change after initial placement. |
| `sleep` | From `no-event`, disk 2 sleeps from hour 1 to 5. |
| `departure` | Instead of sleeping, 2 leaves permanently at hour 1. Allow seven hours for repair. Compare with `no-event`. |
| `churn` | Add two shared outages of 4, 6 and 7 to `departure`, hours 2-4 and 8-10. |
| `small-objects` | From `no-event`, reduce each leaf to 1 KiB. Same paths and read count, not the same useful bytes. |
| `retention-keep` | From `no-event`, edit leaf 2 in place at hour 8. Allow four hours to propagate. Keep both editions. |
| `retention-unpin` | From `retention-keep`, unpin the first edition at hour 13 without collection. Remove its unique logical bytes at hour 14. |

### Screen for investigation, not adoption

Before replay, fix all cells and [these mappings](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/report.rs).
For each seed, divide by **all** measured interface bytes or **all**
durable byte-time in that cell. Each charge appears at most once per
family. Never sum the ceilings. No alternative has run in this matrix.

| Family | Gross diagnostic ceiling | Supported subset to investigate |
| --- | --- | --- |
| Timing | Automatic pulls when three durable copies already existed and a sleeping holder later returned with the same bytes. Count probes, transfers and resulting surplus. | Only redundant successful transfers. Separately, excess storage after the returns, even if the download filled an accessible slot at the time. |
| Coordination | All contenders when pending repairs already covered the actual deficit, including the extra launch. Count their calls and resulting surplus. | Only successful redundant downloads in those races and their excess storage. Do not assume the last starter lost the race. |
| Inventory | All encoded `HasObject` probes and root announcements, including retries and replies. Root listings are discovery. | Repeated identifier fields on both interfaces of acknowledged maintenance probes to the same peer by the same caller in this window. Leave the first mention, version and every fresh reply. Unseen holders are not bytes saved. |

Apply HE-04's redundancy exclusions: no pins, volunteers, unresolved
outcomes, last independent paths or transfers filling accessible slots.
For storage require the first three copies still accessible from the
observer on at least two sites (adjacent slots share one). Count no
required residence. This is a subset of **observed charges**, not a claim
that a safe policy can remove them. In particular, repeating a content
identifier (CID) does not prove an old answer is still valid.

Use 20 paired development seeds `10000..=10019` on each profile. Use
[paired statistics](../../../crates/collective-sim-cli/src/compare/stats.rs)
on exact ratios: nearest-rank median and percentile 95% interval from
10,000 paired resamples, seed 20261223. Compare cost ratios with their
control **within seed**; compare each subset share with zero. A replay
adds no sample. Intervals are per cell, not simultaneous guarantees.

Proceed to investigate if a subset median reaches 10% with lower bound
strictly above zero on a complete cell. Exclude cells with failed reads,
missed repairs or edits, lost objects, incomplete retirements or unresolved
pulls from qualification, not from reporting. No-go requires every
relevant ceiling below 5% even at its largest seed, with complete evidence.
Otherwise report inconclusive, including undefined shares. Stricter
downstream safety and evidence gates still apply.

## Run the comparison

Run from the repository root on a clean checkout. Use one executable
and fresh paths. Keep raw observations temporary. No Holdout required
or permitted.

```sh
cargo build --locked --release -p collective-sim-cli
d=$(mktemp -d "$TMPDIR/he06.XXXXXX")
sim=target/release/collective-sim-cli
for pass in first replay; do
  "$sim" hosting-breakdown --output "$d/$pass.json"
  "$sim" sensitivity-experiment --seeds 1000..=1004 \
    --output "$d/timers-$pass.json"
done
cmp "$d/first.json" "$d/replay.json"
cmp "$d/timers-first.json" "$d/timers-replay.json"
```

The [driver](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/mod.rs)
freezes the schedules, ordered demand, budgets, profiles, rules and
targets before the first simulation. It checks the source file hashes
against locked provenance, never using baseline measurements. Each
observation must match a fresh unmetered run including trace, telemetry,
scores and safety. Keep the limits of 32 hosts, 512 boundaries, 4,096
sparse diagnostics and 65,536 attempts or repair events per run. Fail
on overflow, mismatched inputs, missing cells or unreconciled totals.
Publish only a complete index of at most 128 KiB to a new path.
