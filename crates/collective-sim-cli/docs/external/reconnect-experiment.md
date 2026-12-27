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
