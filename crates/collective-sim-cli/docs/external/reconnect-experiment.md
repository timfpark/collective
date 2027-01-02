# Recognizing a library after it moves

Run the [ADR 0021 return trial](../../../../docs/adrs/0021-scoped-peer-identities.md#implementation-follow-up)
from the repository root:

```sh
cargo run --locked -q -p collective-sim-cli -- reconnect-experiment \
  --seeds 1000..=1004 --output "$TMPDIR/reconnect.json"
```

Omit `--output` for the summary alone. `--seeds` can select a subset
of those five seeds. Every run starts fresh and repeats once. A changed
trace or measurement, a wrong verified session, lost pinned bytes, a bad
content hash or a budget violation stops the command.

## What the laptop knows

This is not [discovery](./bootstrap-experiment.md). Both arms get the
same introductions, admission, clock, host changes, faults and limits.
The laptop verifies the library before sleeping at 3 virtual seconds.
At 10 seconds it wakes without a live session. It has **5 seconds from
wake** to prove the intended service's key on a fresh connection.

- `fixed_contacts` tries the remembered contact. Both arms honor trusted
  loss notices and explicit new introductions.
- `scoped_updates` can also ask a known peer in the same pool for signed
  statements after a failed attempt. Check the whole batch before trying
  the resulting route. The forwarder's session never counts as a return.

| Case | What happens while away or on return |
| --- | --- |
| `unchanged` | Prove the same key again at the same address. |
| `move` | The old address goes offline. Drop the first update request after transmission. |
| `old_address_reassigned` | Another tenant answers at the old address with its own key. |
| `sleep_through_expiry` | The original contact expires at 5 seconds. A fresh revision names the same address. |
| `reordered` | Delay delivery until 11 seconds. Send revision 3, then 2, then 3 again. |
| `delayed_past_deadline` | The new service is live but the update is withheld past the deadline. |
| `planned_rotation` | Both keys sign the transition. Verify the successor's own contact and session. Keep one lineage. |
| `key_loss_reintroduced` | Confirm a replacement independently. Count a return to a **new** identity with no prior service credit. |
| `conflict`, `withdrawal`, `key_loss` | Expect **no return**. A higher revision cannot settle conflicting statements, a replay cannot undo withdrawal and a transition cannot restore a lost key. |

## Reading the report

In `reconnect_experiment` JSON (schema 1), match `workload` source hashes,
`simulator_version`, `conditions`, profile hashes and ordered `seeds`.
Pair by profile, case and seed under `profiles.<name>.cases.<case>.pairs`.
Peer and lineage labels (`original` or `replacement`) are local to the
case. They are not serving identities.
`direct` and simulated `tor` use the separate `broadband` profiles.
Mixed `dual` uses `fiber`: a private blind helper on Tor shares a machine
with direct and Tor-only public services. Both other sessions must stay
live. They are not fallback routes or extra samples.

- Each case and profile has a `summary` by arm. Divide `verified_reconnects`
  (including `new_identity_returns`) by `eligible_returns`. `failures`
  excludes expected `refusals`. An unreachable fixed address is not
  evidence that the laptop learned of a withdrawal or conflict.
- `verified_ns` is the offset from wake, not from the last dial.
  Nearest-rank p50 and p95 use verified completions only. Mark them
  censored below 50% and 95% completion respectively. No completions
  means `null`, never zero latency. No eligible returns means a null rate.
- `update_attempts` shows absolute virtual times and decisions. Count
  each nonempty request and reply once at the sender, including drops,
  refusals and retries. Allow three statements and one retry in total.
  `wire_bytes` also includes post-wake session proofs. The messages use
  fixture tickets, not production signature or handshake sizes.

## Audit every scoped emission

```sh
cargo run --locked -q -p collective-sim-cli -- reconnect-experiment \
  --audit --seeds 1000..=1004 --output "$TMPDIR/reconnect-audit.json"
```

`--audit` checks both arms and their replays from startup through session
closure, including the other hosts, failed lookups, rejected proofs and
dropped requests. In the reassignment case the new tenant is in the same
pool but cannot prove the old identity. The audit does not change the
laptop's choices, trace or timed measurements.

Read `audit` on each arm of each pair. `emitted_events` counts scoped
trace entries and must equal `inspected_events`. The audit also reconciles
listener registrations, endpoint lookups, proof tickets, actual frames
and each host's byte and operation counters. `requests` includes stream
opens, `replies` includes their acknowledgments, and `connection_reuses`
counts calls after the first on a verified connection. `advertisements`
counts forwarded statements and root announcements. Unlike `wire_bytes`,
`tx_bytes` and `rx_bytes` cover the entire run. A dropped request costs
sender bytes even if the receiver sees nothing.

`profiles.dual.shared_roles` holds a **separate** replayed trial per seed.
One library serves direct and Tor-only public collections and two private
pools. It reads and publishes while serving an open stream. Readers may
reuse a connection within a window, never across a collection or destination
switch, reset or idle expiry. Each publication needs a fresh identity,
connection and circuit even to the same peer.

A coverage gap or any [ADR 0012 violation](../../../../docs/adrs/0012-threat-model-and-privacy-goals.md#2a-deterministic-network-wide-protocol-hygiene-audits)
stops the command with exit code 1. Check for identity or endpoint overlap,
private identifiers or visible child links outside the pool, key or pin
disclosure, shared circuits or connections, and forbidden direct dials.
Diagnostics use the seed, case and local event or call numbers, not
credentials or payloads. Only a clean run writes a report.

### Bounded privacy fixture

Run the [Dimension 7 safety checks](../../../../docs/adrs/0034-qualifying-scorecard-dimensions.md#d7-privacy)
and their failure controls from the repository root:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e reconnect
```

In the `--audit` report, read `profiles.dual.shared_roles[].privacy_hygiene`.
The `scoped_sessions` fixture (version 1) pairs `shared_roles` with the
same seed's `move/scoped_updates`. That case includes a failed dial, a
request dropped after transmission and a retry. Neither the pairing nor
replay adds traffic or samples. Only generated, in-process data is used.

Each `invariants` entry requires zero `violations` and names its coverage:

| Counter | What was checked |
| --- | --- |
| `outsider_private_leak_count` | `private_membership_checks` covers listeners, callers and resolved peers in two private pools. Check all offered frames for misplaced identifiers and verified objects for foreign child links. |
| `identity_or_endpoint_overlap_count` | `dial_windows` includes failed attempts. Match serving names and endpoints to the listener and keep reader and publisher identities separate across windows. |
| `wire_key_or_pin_leak_count` | `key_or_pin_frames` counts every shared-role frame scanned for generated keys and every update request and reply checked for extra fields, including the dropped request. |
| `circuit_isolation_violation_count` | `transfers` counts proofs and calls. Check connection bindings, circuit lifetimes and chunks. `reused_streams` counts streams opened on an already used connection. |
| `forbidden_direct_dials` | `tor_only_dials` counts all attempts that require simulated Tor, including private ones, whether or not a listener answered. |

Each case must reconcile `inspected_events` with `emitted_events` and
close every dial, including failures. Missing evidence or an unexercised
required boundary fails the fixture even if the reads verified. On
individual `audit` rows, an inapplicable counter and its `coverage` are
`null`, not zero. For example, a direct-only run has no Tor-only dials.

This checks protocol rules, **not anonymity**. The separate estimates for
[readers](./reports.md#simulated-reader-linkability) and
[holders and publishers](./reports.md#simulated-holders-and-publishers)
never consume this audit. Stage 3 remains inactive. Before adoption, [ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#scenario-tiers-dual-profiles-paired-seeds-and-holdouts)
requires paired Full runs (20 seeds), then a frozen candidate and a
separate protected Holdout (disjoint and unseen seeds). Check gains,
active floors, integrity, budgets, pins and replay separately on direct,
simulated Tor and mixed profiles. Never tune on Holdout or rebaseline here.
Rollout also requires independent human review and live direct and
bridged-Tor leak checks. The disposable public preview stays loopback-only.

## Five-seed observations

| Profile | Arm | Verified / eligible | Expected refusals | p50 ms | p95 ms | Update messages / bytes | Retries |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct | Fixed | 10/40 | 15 | 21.913 censored | 22.670 censored | 0 / 0 | 0 |
| Direct | Scoped | 35/40 | 15 | 86.801 | 2,666.148 censored | 165 / 3,900 | 10 |
| Simulated Tor | Fixed | 10/40 | 15 | 705.318 censored | 722.402 censored | 0 / 0 | 0 |
| Simulated Tor | Scoped | 35/40 | 15 | 2,342.062 | 4,273.260 censored | 165 / 3,900 | 10 |
| Mixed | Fixed | 10/40 | 15 | 693.368 censored | 717.725 censored | 0 / 0 | 0 |
| Mixed | Scoped | 35/40 | 15 | 2,208.620 | 4,244.399 censored | 165 / 6,340 | 10 |

Fixed contacts completed only unchanged and independently reintroduced
returns. Neither arm completed any late-update return. No wrong peer
earned credit. These cases do not estimate real-world frequencies,
establish privacy or justify deployment. They change neither the
scorecard nor the [public loopback preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md).
