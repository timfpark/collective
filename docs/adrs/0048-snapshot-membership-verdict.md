---
title: Keeping eight temporary snapshot joins
description: Why simulated reads at 10,000 names and a small loopback rehearsal do not qualify a larger catalog.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - snapshot membership
  - reader limits
  - scorecard
estimated_reading_time: 3
subsystems:
  - CLI
  - Filesystem
  - Simulation
  - Scorecard
  - Docs
---

## Decision summary

Status: Proposed. Human review and merge required.

**Inconclusive. Keep eight temporary joins.** A join gives a snapshot
a local name after verifying its root directory. The [SCM-6 comparison](../../scorecard/records/scm-6/README.md)
found no extra traffic or delay on matched simulated reads. It did not
establish the memory cost of 10,000 names in a real process. One
shutdown exceeded the relative allowance in a short rehearsal.

**Keep [#505](https://github.com/timfpark/collective/issues/505) blocked.**
Closing [#504](https://github.com/timfpark/collective/issues/504) or
accepting this record is not rollout approval. This applies
[ADR 0045](./0045-joined-snapshot-membership.md#qualification-or-no-winner)
without changing its rules. No new limit, command, permission, stored
format or scorecard floor.

## What changes for a reader?

Nothing. Readers must still give up one name before joining a ninth
distinct snapshot. Leaving one keeps the others and any independently
confirmed shares. Names end when the [prompt or foreground host](../../crates/collective-cli/docs/external/README.md)
that owns them exits. Joining gives no offline guarantee or right to
serve. Draft snapshots stay public, in memory and on same-machine loopback.

Raising the slot count would keep a host and route for every idle name.
Automatically dropping the least recently used name could
redirect a later command. The alternative worth testing remains a byte
budget for names and indexes, with readers borrowed only during work.
The [stress stops](../../scorecard/records/scm-6/README.md#stress-stops)
depend on allocation growth and a test cutoff. Neither is a safe count
to ship. The 16 MiB shared cache limits raw bytes, not process memory.

## Why neither qualify nor reject?

The catalog verified 10,000 roots per seed on each simulated network.
Switching between two archives still cost four requests. Virtual time
does not measure local lookup, allocation or shutdown. The
[loopback rehearsal](../../scorecard/records/scm-6/README.md#machine-rehearsal)
stopped at 1,000. With one join, stopping a standalone owner during a
read took 10.979 ms at the 95th percentile against a 10.379 ms allowance.
That is a warning, not a pass. Two trials on macOS 26.7.5 cannot
establish a regression under the 20-trial reference rule. We observed
no safety violation that would require rejection at any scale.

Keep [#488](https://github.com/timfpark/collective/issues/488)'s
two-collection usability rubric separate. Both checks need the right
root and bytes for `town`, its `music` child and the `music` join,
local controls without peer calls, and `leave town` with `music` still
readable and `notices` still shared. The `membership-v1` opening-speed
measure tests neither human understanding nor the single-collection
`public-preview-v1` task. No user trial was conducted.

## When to reconsider

Require [matched Full and stress evidence](./0045-joined-snapshot-membership.md#matched-runs)
on one clean build, including fresh-process simulation replay and a
[dedicated operator run](../../crates/collective-sim-cli/docs/external/membership-benchmark.md#operator-run-for-scm-6)
on a quiet, powered Apple M5 Max, 18 cores, 128 GiB, macOS **26.7.4**.
Use a reviewed, unprivileged `--heap-probe` and document its attribution.
In **every** 10,000-join trial require at most 2,048 additional live
bytes per join including startup capacity and allocator overhead but
excluding distinct raw bytes, and 4,096 additional resident bytes per
join including raw bytes. Neither substitutes for the other.

Recheck both owner modes, especially active shutdown. Reject a required
limit or matched tolerance breach, extra read traffic or new failures.
Any safety failure, even in stress, vetoes rollout. Missing required
evidence remains inconclusive. Only a **positive, human-approved
follow-up decision** can select budgets and release the hold.
