---
title: Coverage for deliberate crash-recovery tests
description: When a process can die without writing its coverage counters.
author: Collective contributors
ms.date: 2026-12-28
ms.topic: reference
keywords:
  - adr
  - test coverage
  - crash recovery
estimated_reading_time: 1
subsystems:
  - Tooling
  - CLI
---

## Decision summary

**Keep the real crashes. Exempt only the unflushed counters of a confirmed
victim.** The test must select a live child, send `SIGKILL`, wait for
that same child and verify that signal caused its death. Never infer
intent from a test name, a missing profile or a cleanup kill.

**Scope.** [#427](https://github.com/timfpark/collective/issues/427)
changes coverage accounting for command-line interface (CLI) recovery
tests, not the CLI, the tests selected or the `collective.dx` v1 format.

Status: Accepted; amends [ADR 0024](./0024-engineering-health.md)

## What a passing run can show

The [walkthrough](../../crates/collective-cli/tests/walkthrough.rs)
checks that a crashed share needs fresh consent. A normal exit would
clean up the very socket the test needs to leave behind. An abrupt exit
also prevents the process from saving its execution counts. Treating
every such loss as unexpected made even healthy CLI and workspace runs
unusable for comparison.

Keep `%m-%p.profraw` isolation. The parent records each confirmed death
by test harness and process ID. Match only that child's profile expectation,
if registered. Require independent profiles from all required harnesses
and the usual child-only hits. A failed or ambiguous crash, a conflicting
profile or any other missing evidence still prevents a complete result.

Count every executable production line and region, including changed
lines. Code exercised only by a victim can look uncovered. Accept that
undercount rather than skip recovery tests, add a counter flush to the
shipping CLI or depend on continuous profiling. Report the process count
and omission only in the [run's text evidence](../check-timing.md#measure-coverage-separately).
