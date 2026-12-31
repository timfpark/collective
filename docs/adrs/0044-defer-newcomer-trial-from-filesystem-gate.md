---
title: Deferring the newcomer preview trial from the filesystem layout gate
description: Decouple the five-newcomer loopback preview trial (#209) from the durable filesystem layout decision (#218) while preserving timed usability evidence for #493.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - filesystem
  - usability
  - milestones
  - acceptance
estimated_reading_time: 3
subsystems:
  - CLI
  - Filesystem
  - Docs
---

## Decision summary

**The five-newcomer loopback preview trial
([#209](https://github.com/timfpark/collective/issues/209)) no longer
gates the durable filesystem layout decision
([#218](https://github.com/timfpark/collective/issues/218)) or
Milestone 1 (`M1 — My collection`).** Move `#209` to
`M2 — My protected collection` and keep it open until five uncoached,
clean-account timed runs are recorded.

**No filesystem or usability bar is lowered.** Every technical gate on
`#218` remains in effect: paired Full, locked and unseen simulation
results (`#498`, `#589`), strict history independence across clean
imports and incremental edits, real small-machine and verified cold-disk
measurements on approved hardware prepared by `#634`, and explicit human
approval. `#209` is **not** closed on interim qualitative notes, and
[#493](https://github.com/timfpark/collective/issues/493) continues to
require five uncoached clean-account timed trials to qualify the Day-1
usability baseline without inferred completions.

**Scope.** This amendment changes only the prerequisite link between
`#209` and `#218` in [ADR 0032](./0032-collective-0-1-acceptance.md). It
does not approve a filesystem layout, authorize hardware runs or alter
any security, storage or consent gate.

Status: Accepted; amends
[ADR 0032](./0032-collective-0-1-acceptance.md)

## Problem and constraints

[ADR 0032](./0032-collective-0-1-acceptance.md#no-filesystem-shortcut)
originally required a completed `#209` trial before lifting `#218`. That
placed `#209` ahead of the entire M1 critical path: durable filesystem
specification and freeze (`#350`–`#352`), local-edition storage and CLI
commands (`#330`, `#331`, `#353`–`#356`), and M1 exit evidence (`#358`,
`#359`).

In practice, `#209` and `#218` test different things:

- **`#209`** observes newcomers joining and leaving a shared snapshot in
  the public loopback preview — checking whether they understand the
  network boundary, temporary cache, serving and donation defaults, and
  session exit commands.
- **`#218`** decides the durable byte layout for immutable directories
  and file manifests based on cold-read metadata limits, history
  independence, and real small-machine / cold-storage measurements.

Volunteer availability over the holidays stalled collection of five
clean timed `#209` runs even after interim qualitative feedback was
already logged and tracked (`#409`, `#410`, [ADR 0035](./0035-collection-cli.md),
[ADR 0042](./0042-read-only-snapshot-mounts.md)) and
[FSX-18](../../scorecard/records/fsx-18/README.md) (`#589`) qualified a
candidate adaptive layout.

## Alternatives considered

1. **Keep `#209` blocking `#218`.** Rejected because holiday scheduling
   for a reader-preview usability study blocks offline local-folder
   implementation (`M1`) without adding technical evidence to the
   filesystem byte-layout decision.
2. **Close `#209` on the interim qualitative observations.** Rejected
   because `#209` explicitly requires five timed clean-account runs and
   `#493` prohibits inferred completions or substituting qualitative
   notes for timed Day-1 usability evidence.
3. **Decouple `#209` from `#218`, defer `#209` to M2, and keep `#209`
   open (chosen).** Unblocks `#218` once `#634` hardware measurements
   are recorded, while keeping `#209` and `#493`'s evidence bar intact.

## Consequences and boundaries

- **Unblocked path:** `#218` now depends on `#217`, `#589`, `#634` (plus
  actual Mac and Raspberry Pi cold-storage measurements) and explicit
  human approval.
- **Usability rigor preserved:** `#209` remains open in M2 for five
  clean timed participant runs, and `#493` remains gated on `#209`.
- **Accepted trade-off:** M1's offline CLI commands (`#331`–`#356`) will
  be implemented before five timed preview-reader runs complete, relying
  on the interim qualitative feedback already captured on `#209` until
  the timed trials run in M2.
