# What do two public blog releases cost?

**Reuse the reviewed tree and write a separate public commit.** In this
trial, saving more drafts cost Sam local space but added no public objects,
requests or bytes over publishing just the two releases. Hiding drafts
in a listing is not enough: the deliberately disclosing commit revealed
both a private note and a local parent identifier even though its only
visible link was the approved directory. On the tiny blog it was cheaper
(156 versus 160 bytes) and still disqualified.

This is advisory evidence for [ADR 0033](../../../../docs/adrs/0033-public-releases-and-local-history.md#test-the-boundary-before-building-on-it),
not a new command in `collective`, a scorecard or a deployment decision.
Run from the repository root with an unused temporary output path:

```sh
cargo run --locked --release -q -p collective-sim-cli -- \
  publication-experiment --output "$TMPDIR/publication.json"
```

Omit `--output` for just the verdicts. The trial uses synthetic files,
in-memory stores, draft objects and test signatures. The draft head does
not sign a publication number. Here both readers start at verified public
genesis. No encrypted projection, disk timings, live service, dual routing
or Holdout. Do not use these sizes as durable format estimates.

## What changes

- `public_only` imports just two approved blogs. `separate` saves the
  whole folder, including a private sibling. With two skipped saves,
  E2 adds `next.html` and a draft, E3 removes the draft and E4 corrects
  the post. Review **all** of E4's blog against P1, including `next.html`.
  P2 names P1, never E3. Changing just the parent changes the commit's
  content identifier (CID), not the tree or any of its bytes.
- Repeat with 0, 2 and 100 intervening saves in the same 101 seconds.
  `correction` uses the [8 KiB post](./filesystem-experiment.md#personal-web).
  `tiny-shared` also reverses the heading and correction edits, reuses
  the index file under a second name and adds a public title.
- Maya and Jo start cold. Sam withdraws P1, installs P2 and crashes after
  flush before acknowledgement. Recovery checks the saved result without
  signing again. Maya follows with P1 cached. Reject a corrupt P2 reply,
  then retry a dropped directory request. Jo reopens P1 without updating.
  `latest` unpins P1 on Sam and Maya, waits one second and collects it;
  `archive` explicitly keeps both releases and linked history indexes.
- After timing, a separate client reads a photo, loses access when its
  owner withdraws it and can still fetch the blog. Both arms receive the
  same direct fetch and presence requests for every private-only CID,
  withdrawn object and photo outside the blog grant. Deny before lookup.
  These probes are not normal reader traffic. Readers can still infer
  changes from approved content, names, public history, equality, sizes
  and timing. This is neither anonymity nor redaction.

## Paired results

Each of 12 cases ran on direct and simulated Tor separately, with the
same 20 seeds (`10000..=10019`) per profile. Each arm repeated every
seed from scratch; only one run counted. Any safety, disclosure, missed
negative control, cost-limit or replay failure stops the command.

Across all 24 comparisons, peak publisher bytes, publisher byte-time
and release metadata **regressed**. No traffic or catch-up gain:
all paired differences were zero (`NOISE`, inconclusive, p = 1). The
[paired test](../internal/scoring.md#compare-paired-seeds) requires a
median effect of at least 5% of the control median, a 95% interval clear
of zero and two-sided Wilcoxon p < 0.05 in the same direction.

For `correction-2-latest`, each publication added 131 bytes of private
mapping and outcome metadata. One extra flush reserved 185 bytes for P1
and 219 for P2 (254 maximum across cases). P2 reused all 8,835 tree
bytes and added a 141-byte commit. Recovery verified eight objects
(9,254 bytes) locally in one pass after reopening the host. Retirement
reclaimed 8,750 bytes on Maya but only 105 on Sam: his local saves still
needed the original files.

| Profile | Extra peak bytes | Extra publisher byte-seconds, median [95% interval] | Maya P2 median seconds |
| --- | ---: | ---: | ---: |
| Direct | 2,900 | 381,470 [381,462, 381,497] | 30.218 |
| Simulated Tor | 2,900 | 391,303 [391,245, 391,323] | 32.598 |

Both arms sent 19,152 bytes for the two P1 reads and 9,589 for Maya's
P2 on each profile, including failures. The dropped request explains
36 fewer received bytes and a 30-second timeout. With 100 skipped saves,
the extra peak reached 86,484 bytes on this same layout and retention.

## Reading the temporary report

Match `build`, `policy_sha256`, `link_profiles_sha256` and each
`workload_sha256`. For the four-save result above the macOS arm64
release executable, policy and workload SHA-256 digests were, in order:

```text
3d4499c333081b989f930ccd01986d5523cae3fb28bc1df1d48c2f4e4b72f2ca
dc4aef9378626761ddfcb939dff448d3368460ea96a4b6ad1376515710930787
90f6be1cfd1aeeaca6612050f5eec23685127f6a52638a1b80be0a3db48e59c2
```

`cases[].profiles[].paired` reports separate minus control and worst
seeds. Raw time is nanoseconds. Use exact integers for `*_byte_ns`.
In `runs[]`, `matched` contains observations checked equal across arms.
Count [sender bytes or interface bytes](./traffic-experiment.md#two-ways-to-count),
never their sum. The [storage categories](./storage-experiment.md#read-one-run)
charge each CID once per store. The scope split assigns shared bytes to
approved objects first. `private_only_object_byte_ns` means only local
saves still require the object, not that its bytes were never public.
Add unreclaimed bytes and local metadata to those two object categories,
not the overlapping shared and private metadata annotations.
